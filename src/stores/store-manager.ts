import { CircuitState } from "../types";
import type { StoreHealth } from "../types";
import type { BreakerStore, WindowCounts } from "./store.interface";
import { RedisStore } from "./redis.store";
import { SQLiteStore } from "./sqlite.store";
import { MemoryStore } from "./memory.store";

const REDIS_META_THRESHOLD = 3;
const REDIS_META_RESET_SECS = 30;
const REDIS_TIMEOUT_MS = 200;

/**
 * Multi-store fallback orchestrator.
 *
 * Wraps Redis, SQLite, and Memory stores. Applies the circuit breaker pattern
 * to Redis itself (meta-breaker) to provide automatic failover.
 *
 * The meta-breaker state is stored entirely in-process (per-instance).
 * It cannot use Redis (circular) or SQLite (adds latency to the fallback path).
 */
export class StoreManager implements BreakerStore {
  private redisStore: RedisStore | null;
  private sqliteStore: SQLiteStore;
  private memoryStore: MemoryStore;

  // Meta-breaker state — in-process only
  private redisFailures = 0;
  private redisCircuitOpen = false;
  private redisRecoveryTime = 0;
  private lastSQLiteError = false;
  private readonly pendingRedisResets = new Set<string>();

  constructor(
    redisStore: RedisStore | null,
    sqliteStore: SQLiteStore,
    memoryStore: MemoryStore
  ) {
    this.redisStore = redisStore;
    this.sqliteStore = sqliteStore;
    this.memoryStore = memoryStore;
  }

  async getState(name: string): Promise<CircuitState> {
    // Check memory cache first (cache-aside pattern)
    if (this.memoryStore.hasFreshEntry(name)) {
      return this.memoryStore.getState(name);
    }

    return this.withFallback(
      async () => {
        if (!this.redisStore) throw new Error("No Redis");
        const state = await this.redisStore.getState(name);
        return state;
      },
      async () => {
        const state = await this.sqliteStore.getState(name);
        // Cache the SQLite result in MemoryStore so subsequent reads
        // within the TTL don't hit SQLite again (M7 fix).
        this.memoryStore.updateCache(name, state);
        return state;
      },
      () => this.memoryStore.getState(name)
    );
  }

  async setState(
    name: string,
    state: CircuitState,
    ttl?: number
  ): Promise<boolean> {
    if (this.redisStore) {
      let redisApplied: boolean | null = null;
      try {
        // State transitions must not be raced with a local timeout: Redis
        // commands cannot be cancelled, so a timed-out transition could still
        // commit later and diverge from local fallback state.
        redisApplied = await this.redisStore.setStateIfFresh(name, state, ttl);
        this.redisFailures = 0;
      } catch {
        this.redisFailures++;
        if (this.redisFailures >= REDIS_META_THRESHOLD) {
          this.redisCircuitOpen = true;
          this.redisRecoveryTime = Date.now() + REDIS_META_RESET_SECS * 1000;
        }
      }

      if (redisApplied === false) {
        // Redis rejected an older transition. Drop local cache so the next read
        // refreshes from Redis instead of serving the stale attempted state.
        this.memoryStore.invalidate(name);
        return false;
      }

      if (redisApplied === true) {
        // RedisStore already updated MemoryStore with the same monotonic
        // version it wrote to Redis. Do not overwrite it here with Date.now().
        await this.trySQLite(() => this.sqliteStore.setState(name, state, ttl));
        return true;
      }
    }

    // Always update memory immediately
    await this.memoryStore.setState(name, state, ttl);

    // SQLite is persistent fallback, but failures must not break callers.
    await this.trySQLite(() => this.sqliteStore.setState(name, state, ttl));
    return true;
  }

  async incrementFailure(name: string, windowSecs: number): Promise<number> {
    // Always write to Memory + SQLite for consistency during failover.
    // This ensures that when Redis goes down, SQLite already has accurate
    // failure counts instead of stale data (H4 fix).
    const memoryCount = await this.memoryStore.incrementFailure(name, windowSecs);
    const sqliteCount = await this.trySQLite(
      () => this.sqliteStore.incrementFailure(name, windowSecs)
    );

    // Use Redis count if available (most accurate with sliding window)
    if (this.redisStore) {
      try {
        await this.flushPendingRedisReset(name);
        if (this.pendingRedisResets.has(name)) {
          return sqliteCount ?? memoryCount;
        }
        const redisCount = await this.withRedis(
          () => this.redisStore!.incrementFailure(name, windowSecs)
        );
        if (redisCount !== null) return redisCount;
      } catch {
        // Redis failed — fall through to SQLite count
      }
    }

    // Prefer SQLite count over memory (SQLite is persistent)
    return sqliteCount ?? memoryCount;
  }

  async resetFailures(name: string): Promise<void> {
    if (this.redisStore) {
      try {
        await this.redisStore.resetFailures(name);
        this.redisFailures = 0;
        this.pendingRedisResets.delete(name);
      } catch {
        this.pendingRedisResets.add(name);
        this.redisFailures++;
        if (this.redisFailures >= REDIS_META_THRESHOLD) {
          this.redisCircuitOpen = true;
          this.redisRecoveryTime = Date.now() + REDIS_META_RESET_SECS * 1000;
        }
      }
    }

    // Reset local stores after the authoritative Redis counters have cleared.
    await this.memoryStore.resetFailures(name);
    await this.trySQLite(() => this.sqliteStore.resetFailures(name));
  }

  async incrementSuccess(name: string, windowSecs: number): Promise<void> {
    // Always update memory + SQLite
    await this.memoryStore.incrementSuccess(name, windowSecs);
    await this.trySQLite(() => this.sqliteStore.incrementSuccess(name, windowSecs));

    if (this.redisStore) {
      await this.withFallback(
        () => this.redisStore!.incrementSuccess(name, windowSecs),
        async () => {},
        async () => {}
      );
    }
  }

  async getWindowCounts(name: string, windowSecs: number): Promise<WindowCounts> {
    if (this.redisStore) {
      await this.flushPendingRedisReset(name);
      if (this.pendingRedisResets.has(name)) {
        return this.trySQLiteOrMemory(
          () => this.sqliteStore.getWindowCounts(name, windowSecs),
          () => this.memoryStore.getWindowCounts(name, windowSecs)
        );
      }
    }

    return this.withFallback(
      async () => {
        if (!this.redisStore) throw new Error("No Redis");
        return this.redisStore.getWindowCounts(name, windowSecs);
      },
      () => this.sqliteStore.getWindowCounts(name, windowSecs),
      () => this.memoryStore.getWindowCounts(name, windowSecs)
    );
  }

  /**
   * Execute with automatic fallback: Redis → SQLite → Memory.
   *
   * Every Redis call is raced against a 200ms timeout.
   * Failures accumulate toward the meta-breaker threshold.
   */
  private async withFallback<T>(
    redisFn: () => Promise<T>,
    sqliteFn: () => Promise<T>,
    memoryFn: () => Promise<T>
  ): Promise<T> {
    // If Redis meta-circuit is open, skip directly to SQLite
    if (this.redisCircuitOpen) {
      if (Date.now() >= this.redisRecoveryTime) {
        // Try to recover — HALF_OPEN equivalent
        this.redisCircuitOpen = false;
      } else {
        return this.trySQLiteOrMemory(sqliteFn, memoryFn);
      }
    }

    // Try Redis with timeout
    try {
      const result = await this.raceWithTimeout(redisFn, REDIS_TIMEOUT_MS);
      // Success — reset meta-breaker
      this.redisFailures = 0;
      return result;
    } catch {
      // Redis failed or timed out
      this.redisFailures++;
      if (this.redisFailures >= REDIS_META_THRESHOLD) {
        this.redisCircuitOpen = true;
        this.redisRecoveryTime =
          Date.now() + REDIS_META_RESET_SECS * 1000;
      }
      return this.trySQLiteOrMemory(sqliteFn, memoryFn);
    }
  }

  /**
   * Try Redis only (no fallback chain). Returns null if Redis fails.
   * Used by incrementFailure where all stores are written to.
   */
  private async withRedis<T>(fn: () => Promise<T>): Promise<T | null> {
    if (this.redisCircuitOpen) {
      if (Date.now() >= this.redisRecoveryTime) {
        this.redisCircuitOpen = false;
      } else {
        return null;
      }
    }

    try {
      const result = await this.raceWithTimeout(fn, REDIS_TIMEOUT_MS);
      this.redisFailures = 0;
      return result;
    } catch {
      this.redisFailures++;
      if (this.redisFailures >= REDIS_META_THRESHOLD) {
        this.redisCircuitOpen = true;
        this.redisRecoveryTime = Date.now() + REDIS_META_RESET_SECS * 1000;
      }
      return null;
    }
  }

  private async trySQLiteOrMemory<T>(
    sqliteFn: () => Promise<T>,
    memoryFn: () => Promise<T>
  ): Promise<T> {
    try {
      const result = await sqliteFn();
      this.lastSQLiteError = false;
      return result;
    } catch {
      this.lastSQLiteError = true;
      return memoryFn();
    }
  }

  private async trySQLite<T>(sqliteFn: () => Promise<T>): Promise<T | null> {
    try {
      const result = await sqliteFn();
      this.lastSQLiteError = false;
      return result;
    } catch {
      this.lastSQLiteError = true;
      return null;
    }
  }

  private async flushPendingRedisReset(name: string): Promise<void> {
    if (!this.redisStore || !this.pendingRedisResets.has(name)) return;
    if (this.redisCircuitOpen && Date.now() < this.redisRecoveryTime) return;

    try {
      await this.redisStore.resetFailures(name);
      this.pendingRedisResets.delete(name);
      this.redisFailures = 0;
      this.redisCircuitOpen = false;
    } catch {
      this.redisFailures++;
      if (this.redisFailures >= REDIS_META_THRESHOLD) {
        this.redisCircuitOpen = true;
        this.redisRecoveryTime = Date.now() + REDIS_META_RESET_SECS * 1000;
      }
    }
  }

  /**
   * Race a function against a timeout, ensuring the timer is always cleared.
   * Uses a settled flag to prevent double-resolve/reject.
   */
  private raceWithTimeout<T>(fn: () => Promise<T>, ms: number): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      let settled = false;

      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          reject(new Error("Redis timeout"));
        }
      }, ms);

      let operation: Promise<T>;
      try {
        operation = fn();
      } catch (err) {
        clearTimeout(timer);
        settled = true;
        reject(err);
        return;
      }

      operation
        .then((result) => {
          clearTimeout(timer);
          if (!settled) {
            settled = true;
            resolve(result);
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

  /**
   * Get current store health status.
   */
  getStoreHealth(): StoreHealth {
    let currentLayer: StoreHealth["currentLayer"];

    if (this.redisStore && !this.redisCircuitOpen) {
      currentLayer = "redis";
    } else if (this.lastSQLiteError) {
      currentLayer = "memory";
    } else {
      currentLayer = "sqlite";
    }

    return {
      currentLayer,
      redis: {
        open: this.redisCircuitOpen,
        failures: this.redisFailures,
        recoversAt: this.redisCircuitOpen ? this.redisRecoveryTime : null,
      },
    };
  }

  /**
   * Get the underlying Redis store (for distributed lock operations).
   */
  getRedisStore(): RedisStore | null {
    if (this.redisCircuitOpen) return null;
    return this.redisStore;
  }

  /**
   * Get the underlying SQLite store (for audit/queue operations).
   */
  getSQLiteStore(): SQLiteStore {
    return this.sqliteStore;
  }

  /**
   * Get the underlying Memory store.
   */
  getMemoryStore(): MemoryStore {
    return this.memoryStore;
  }

  /**
   * Close all store connections.
   */
  close(): void {
    this.redisStore?.close();
    this.sqliteStore.close();
  }
}
