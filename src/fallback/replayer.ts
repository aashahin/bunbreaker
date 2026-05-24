import { randomUUID } from "crypto";
import { CircuitState, type ReplayerConfig } from "../types";
import type { StoreManager } from "../stores/store-manager";
import type { SQLiteStore } from "../stores/sqlite.store";
import { LocalEventQueue } from "./queue";

type LockBackend = "redis" | "sqlite";

const DEFAULT_CONFIG: ReplayerConfig = {
  batchSize: 50,
  batchDelayMs: 1000,
  maxJitterMs: 5000,
  lockTtlSecs: 30,
  handlerTimeoutMs: 30_000,
};

// Lua script for atomic lock release — prevents releasing another instance's lock
const LUA_RELEASE_LOCK = `
  if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
  else
    return 0
  end
`;

const LUA_RENEW_LOCK = `
  if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("EXPIRE", KEYS[1], ARGV[2])
  else
    return 0
  end
`;

/**
 * Replays queued events when a circuit recovers (OPEN → CLOSED).
 *
 * Three-layered thundering herd prevention:
 * 1. Startup jitter — random delay before starting replay
 * 2. Distributed lock — only one instance replays at a time
 * 3. Batching — bounded throughput from the active replayer
 *
 * Idempotency requirement: all registered handlers MUST be idempotent.
 * bunbreaker does not provide deduplication above the SQLite row level.
 */
export class EventReplayer {
  private readonly config: ReplayerConfig;
  private readonly store: StoreManager;
  private readonly queue: LocalEventQueue;
  private readonly sqliteStore: SQLiteStore;
  private readonly instanceId: string;

  constructor(
    store: StoreManager,
    queue: LocalEventQueue,
    config?: Partial<ReplayerConfig>
  ) {
    this.config = { ...DEFAULT_CONFIG, ...config };
    validateReplayerConfig(this.config);
    this.store = store;
    this.queue = queue;
    this.sqliteStore = store.getSQLiteStore();
    this.instanceId = randomUUID();
  }

  /**
   * Replay pending events for a service.
   *
   * Flow:
   * 1. Wait random jitter (0–maxJitterMs)
   * 2. Attempt distributed lock
   * 3. Fetch and replay events in batches
   * 4. Release lock when done
   */
  async replay(
    service: string,
    handler: (payload: unknown) => Promise<void>
  ): Promise<void> {
    // Pre-check: only replay when circuit is CLOSED (recovered)
    const state = await this.store.getState(service);
    if (state !== CircuitState.CLOSED) return;

    // Layer 1: Startup jitter
    const jitter = Math.random() * this.config.maxJitterMs;
    await this.sleep(jitter);

    // State may have changed while jittering.
    if ((await this.store.getState(service)) !== CircuitState.CLOSED) return;

    // Layer 2: Distributed lock
    const lockKey = this.redisLockKey(service);
    const lockValue = this.instanceId;
    const lockBackend = await this.acquireLock(
      service,
      lockKey,
      lockValue,
      this.config.lockTtlSecs
    );

    if (!lockBackend) {
      // Another instance holds the lock — skip this cycle
      return;
    }

    const heartbeat = this.startLockHeartbeat(service, lockKey, lockValue, lockBackend);

    try {
      if ((await this.store.getState(service)) !== CircuitState.CLOSED) return;

      // Layer 3: Batched replay
      let hasMore = true;

      while (hasMore && heartbeat.isActive()) {
        const batch = this.queue.fetchPending(
          service,
          this.config.batchSize
        );

        if (batch.length === 0) {
          hasMore = false;
          break;
        }

        for (const event of batch) {
          if (!heartbeat.isActive()) break;
          if ((await this.store.getState(service)) !== CircuitState.CLOSED) {
            hasMore = false;
            break;
          }

          try {
            const payload = JSON.parse(event.payload);
            await this.runHandlerWithTimeout(() => handler(payload));
            this.queue.markDelivered(event.id);
          } catch (err) {
            // Log the error for debugging — includes both JSON.parse failures
            // (e.g., corrupt data) and handler failures
            console.warn(
              `[bunbreaker] Replay failed for event ${event.id} (service: ${service}, attempt: ${event.attempts + 1}):`,
              err instanceof Error ? err.message : err
            );
            this.queue.markFailed(event.id, event.attempts + 1);
          }
        }

        if (batch.length < this.config.batchSize) {
          hasMore = false;
        } else {
          // Wait between batches to avoid overwhelming the recovered service
          await this.sleep(this.config.batchDelayMs);

          // Re-check circuit state between batches — if the service started
          // failing again during replay, stop immediately
          const currentState = await this.store.getState(service);
          if (currentState !== CircuitState.CLOSED) {
            hasMore = false;
          }
        }
      }
    } finally {
      heartbeat.stop();
      await this.releaseLock(service, lockKey, lockValue, lockBackend);
    }
  }

  /**
   * Acquire a distributed lock.
   * Uses Redis SET NX EX when available, falls back to SQLite INSERT.
   */
  private async acquireLock(
    service: string,
    key: string,
    value: string,
    ttlSecs: number
  ): Promise<LockBackend | null> {
    const redisStore = this.store.getRedisStore();

    if (redisStore) {
      try {
        // Redis lock — SET NX EX via send() (no native method for NX+EX combo)
        const result = await redisStore
          .getOpsClient()
          .send("SET", [key, value, "NX", "EX", String(ttlSecs)]);

        if (result === "OK") return "redis";
      } catch {
        // Redis failed — fall through to SQLite lock
      }
    }

    // SQLite lock fallback — uses service name (not Redis key format)
    return this.acquireSQLiteLock(service, ttlSecs) ? "sqlite" : null;
  }

  /**
   * Release a distributed lock.
   * Uses Lua script for atomic check-then-delete in Redis.
   */
  private async releaseLock(
    service: string,
    key: string,
    value: string,
    backend: LockBackend
  ): Promise<void> {
    if (backend === "sqlite") {
      this.releaseSQLiteLock(service);
      return;
    }

    const redisStore = this.store.getRedisStore();

    if (redisStore) {
      try {
        // Atomic release via Lua — prevents releasing another instance's lock
        await redisStore
          .getOpsClient()
          .send("EVAL", [LUA_RELEASE_LOCK, "1", key, value]);
        return;
      } catch {
        // Redis failed — fall through to SQLite cleanup
      }
    }

    // SQLite lock cleanup — uses service name (not Redis key format)
    this.releaseSQLiteLock(service);
  }

  private startLockHeartbeat(
    service: string,
    key: string,
    value: string,
    backend: LockBackend
  ): { isActive: () => boolean; stop: () => void } {
    let active = true;
    let renewing = false;
    const intervalMs = Math.max(1000, Math.floor(this.config.lockTtlSecs * 500));

    const timer = setInterval(() => {
      if (renewing) return;
      renewing = true;

      this.renewLock(service, key, value, backend)
        .then((renewed) => {
          if (!renewed) active = false;
        })
        .catch(() => {
          active = false;
        })
        .finally(() => {
          renewing = false;
        });
    }, intervalMs);

    return {
      isActive: () => active,
      stop: () => {
        active = false;
        clearInterval(timer);
      },
    };
  }

  private async renewLock(
    service: string,
    key: string,
    value: string,
    backend: LockBackend
  ): Promise<boolean> {
    if (backend === "sqlite") {
      return this.renewSQLiteLock(service);
    }

    const redisStore = this.store.getRedisStore();

    if (redisStore) {
      try {
        const result = await redisStore
          .getOpsClient()
          .send("EVAL", [
            LUA_RENEW_LOCK,
            "1",
            key,
            value,
            String(this.config.lockTtlSecs),
          ]);

        return result === 1;
      } catch {
        // Redis failed — fall through to SQLite renewal
      }
    }

    return this.renewSQLiteLock(service);
  }

  /**
   * SQLite lock fallback — prevents same-machine contention only.
   * Cross-host contention under Redis failure is accepted (idempotency required).
   */
  private acquireSQLiteLock(service: string, ttlSecs: number): boolean {
    const now = Math.floor(Date.now() / 1000);
    const db = this.sqliteStore.db;

    // Remove expired locks first
    db.run(`DELETE FROM replay_lock WHERE expires < ?1`, [now]);

    try {
      db.run(
        `INSERT INTO replay_lock (service, instance, expires) VALUES (?1, ?2, ?3)`,
        [service, this.instanceId, now + ttlSecs]
      );
      return true;
    } catch {
      // SQLITE_CONSTRAINT_PRIMARYKEY → another instance on this machine holds the lock
      return false;
    }
  }

  private releaseSQLiteLock(service: string): void {
    try {
      this.sqliteStore.db.run(
        `DELETE FROM replay_lock WHERE service = ?1 AND instance = ?2`,
        [service, this.instanceId]
      );
    } catch {
      // Ignore cleanup errors
    }
  }

  private renewSQLiteLock(service: string): boolean {
    try {
      const now = Math.floor(Date.now() / 1000);
      const existing = this.sqliteStore.db
        .query<{ instance: string }, [string]>(
          `SELECT instance FROM replay_lock WHERE service = ?1`
        )
        .get(service);

      if (existing?.instance !== this.instanceId) return false;

      this.sqliteStore.db.run(
        `UPDATE replay_lock SET expires = ?2 WHERE service = ?1 AND instance = ?3`,
        [service, now + this.config.lockTtlSecs, this.instanceId]
      );

      return true;
    } catch {
      return false;
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  private runHandlerWithTimeout(fn: () => Promise<void>): Promise<void> {
    const timeoutMs = this.config.handlerTimeoutMs;
    if (timeoutMs === 0) return fn();

    return new Promise<void>((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          reject(new ReplayHandlerTimeoutError(timeoutMs));
        }
      }, timeoutMs);

      fn()
        .then(() => {
          clearTimeout(timer);
          if (!settled) {
            settled = true;
            resolve();
          }
        })
        .catch((err) => {
          clearTimeout(timer);
          if (!settled) {
            settled = true;
            reject(err);
          }
        });
    });
  }

  private redisLockKey(service: string): string {
    return this.store.getRedisStore()?.getKey(`replay-lock:${service}`)
      ?? `bunbreaker:replay-lock:${service}`;
  }
}

class ReplayHandlerTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Replay handler timed out after ${timeoutMs}ms`);
    this.name = "ReplayHandlerTimeoutError";
  }
}

function validateReplayerConfig(config: ReplayerConfig): void {
  if (!Number.isInteger(config.batchSize) || config.batchSize <= 0) {
    throw new Error(
      `[bunbreaker] Replayer: batchSize must be an integer > 0 (got ${config.batchSize})`
    );
  }

  if (
    typeof config.batchDelayMs !== "number" ||
    !Number.isFinite(config.batchDelayMs) ||
    config.batchDelayMs < 0
  ) {
    throw new Error(
      `[bunbreaker] Replayer: batchDelayMs must be >= 0 (got ${config.batchDelayMs})`
    );
  }

  if (
    typeof config.maxJitterMs !== "number" ||
    !Number.isFinite(config.maxJitterMs) ||
    config.maxJitterMs < 0
  ) {
    throw new Error(
      `[bunbreaker] Replayer: maxJitterMs must be >= 0 (got ${config.maxJitterMs})`
    );
  }

  if (
    !Number.isInteger(config.lockTtlSecs) ||
    config.lockTtlSecs <= 0
  ) {
    throw new Error(
      `[bunbreaker] Replayer: lockTtlSecs must be an integer > 0 (got ${config.lockTtlSecs})`
    );
  }

  if (
    !Number.isInteger(config.handlerTimeoutMs) ||
    config.handlerTimeoutMs < 0
  ) {
    throw new Error(
      `[bunbreaker] Replayer: handlerTimeoutMs must be an integer >= 0 (got ${config.handlerTimeoutMs})`
    );
  }
}
