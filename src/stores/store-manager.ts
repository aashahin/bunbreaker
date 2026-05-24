import { CircuitState } from "../types";
import type { StoreHealth } from "../types";
import type { BreakerStore, StateReadOptions, WindowCounts } from "./store.interface";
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
  private readonly probeGatedBreakers = new Set<string>();
  private closed = false;

  constructor(
    redisStore: RedisStore | null,
    sqliteStore: SQLiteStore,
    memoryStore: MemoryStore
  ) {
    this.redisStore = redisStore;
    this.sqliteStore = sqliteStore;
    this.memoryStore = memoryStore;
  }

  async getState(
    name: string,
    options: StateReadOptions = {}
  ): Promise<CircuitState> {
    this.assertOpen();
    const allowAutoHalfOpen =
      options.allowAutoHalfOpen ?? !this.probeGatedBreakers.has(name);

    // Check memory cache first (cache-aside pattern)
    if (this.memoryStore.hasFreshEntry(name, { allowAutoHalfOpen })) {
      const redisVersion = this.memoryStore.getRedisVersion(name);
      if (redisVersion !== null) {
        this.redisStore?.observeVersion(name, redisVersion);
      }
      return this.memoryStore.getState(name, { allowAutoHalfOpen });
    }

    return this.withFallback(
      async () => {
        if (!this.redisStore) throw new Error("No Redis");
        const state = await this.redisStore.getState(name, { allowAutoHalfOpen });
        return state;
      },
      async () => {
        const state = await this.sqliteStore.getState(name, { allowAutoHalfOpen });
        // Cache the SQLite result in MemoryStore so subsequent reads
        // within the TTL don't hit SQLite again (M7 fix).
        this.memoryStore.updateCache(name, state);
        return state;
      },
      () => this.memoryStore.getState(name, { allowAutoHalfOpen })
    );
  }

  async setState(
    name: string,
    state: CircuitState,
    ttl?: number,
    expectedState?: CircuitState
  ): Promise<boolean> {
    this.assertOpen();

    if (
      this.redisStore &&
      (!this.redisCircuitOpen || Date.now() >= this.redisRecoveryTime)
    ) {
      if (this.redisCircuitOpen) {
        this.redisCircuitOpen = false;
      }

      let redisApplied: boolean | null = null;
      try {
        redisApplied = await this.raceWithTimeout(
          () => this.redisStore!.setStateIfFresh(
            name,
            state,
            ttl,
            undefined,
            expectedState
          ),
          REDIS_TIMEOUT_MS
        );
        this.redisFailures = 0;
      } catch {
        this.recordRedisFailure(true);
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

    // Always update memory immediately. In fallback mode, MemoryStore owns the
    // in-process CAS decision so duplicate transitions do not emit repeatedly.
    const memoryApplied = await this.memoryStore.setState(
      name,
      state,
      ttl,
      expectedState
    );
    if (!memoryApplied) {
      return false;
    }

    // SQLite is persistent fallback, but failures must not break callers.
    await this.trySQLite(() => this.sqliteStore.setState(name, state, ttl));
    return true;
  }

  async incrementFailure(name: string, windowSecs: number): Promise<number> {
    this.assertOpen();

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
    this.assertOpen();

    if (this.redisStore) {
      try {
        await this.redisStore.resetFailures(name);
        this.redisFailures = 0;
        this.pendingRedisResets.delete(name);
      } catch {
        this.pendingRedisResets.add(name);
        this.recordRedisFailure();
      }
    }

    // Reset local stores after the authoritative Redis counters have cleared.
    await this.memoryStore.resetFailures(name);
    await this.trySQLite(() => this.sqliteStore.resetFailures(name));
  }

  async incrementSuccess(name: string, windowSecs: number): Promise<void> {
    this.assertOpen();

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
    this.assertOpen();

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
      this.recordRedisFailure();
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
      this.recordRedisFailure();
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
      this.recordRedisFailure();
    }
  }

  private recordRedisFailure(forceOpen: boolean = false): void {
    this.redisFailures++;
    if (forceOpen || this.redisFailures >= REDIS_META_THRESHOLD) {
      this.redisCircuitOpen = true;
      this.redisRecoveryTime = Date.now() + REDIS_META_RESET_SECS * 1000;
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
    this.assertOpen();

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
    this.assertOpen();

    if (this.redisCircuitOpen) return null;
    return this.redisStore;
  }

  /**
   * Install or replace the Redis store after startup reconnect succeeds.
   */
  async setRedisStore(
    redisStore: RedisStore | null,
    breakerNames: Iterable<string> = []
  ): Promise<void> {
    this.assertOpen();

    const snapshots = redisStore
      ? await this.snapshotFallbackStates(breakerNames)
      : [];

    if (this.redisStore && this.redisStore !== redisStore) {
      this.redisStore.close();
    }

    this.redisStore = redisStore;
    this.redisFailures = 0;
    this.redisCircuitOpen = false;
    this.redisRecoveryTime = 0;
    this.pendingRedisResets.clear();

    if (redisStore) {
      await this.hydrateRedisFromFallback(redisStore, snapshots);
    }
  }

  /**
   * Require a successful registered health probe before this breaker can move
   * from OPEN to HALF_OPEN after resetTimeoutSecs expires.
   */
  setProbeGate(name: string, required: boolean): void {
    this.assertOpen();

    if (required) {
      this.probeGatedBreakers.add(name);
    } else {
      this.probeGatedBreakers.delete(name);
    }
  }

  /**
   * Get the underlying SQLite store (for audit/queue operations).
   */
  getSQLiteStore(): SQLiteStore {
    this.assertOpen();

    return this.sqliteStore;
  }

  /**
   * Get the underlying Memory store.
   */
  getMemoryStore(): MemoryStore {
    this.assertOpen();

    return this.memoryStore;
  }

  /**
   * Close all store connections.
   */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.redisStore?.close();
    this.sqliteStore.close();
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new Error("bunbreaker store manager has been shut down");
    }
  }

  private async snapshotFallbackStates(
    breakerNames: Iterable<string>
  ): Promise<Array<{ name: string; state: CircuitState; ttl?: number }>> {
    const snapshots: Array<{ name: string; state: CircuitState; ttl?: number }> = [];

    for (const name of breakerNames) {
      const options = {
        allowAutoHalfOpen: !this.probeGatedBreakers.has(name),
      };
      const memorySnapshot = this.memoryStore.getStateSnapshot(name, options);
      const snapshot = this.lastSQLiteError
        ? memorySnapshot ?? this.getSQLiteStateSnapshot(name, options)
        : this.getSQLiteStateSnapshot(name, options) ?? memorySnapshot;

      if (!snapshot) continue;

      const ttl =
        snapshot.state === CircuitState.OPEN && snapshot.resetAt !== null
          ? Math.max(1, Math.ceil((snapshot.resetAt - Date.now()) / 1000))
          : undefined;

      snapshots.push({ name, state: snapshot.state, ttl });
    }

    return snapshots;
  }

  private getSQLiteStateSnapshot(
    name: string,
    options: StateReadOptions
  ): { state: CircuitState; resetAt: number | null } | null {
    try {
      this.lastSQLiteError = false;
      return this.sqliteStore.getStateSnapshot(name, options);
    } catch {
      this.lastSQLiteError = true;
      return null;
    }
  }

  private async hydrateRedisFromFallback(
    redisStore: RedisStore,
    snapshots: Array<{ name: string; state: CircuitState; ttl?: number }>
  ): Promise<void> {
    for (const snapshot of snapshots) {
      try {
        const redisState = await redisStore.getState(snapshot.name, {
          allowAutoHalfOpen: false,
        });
        const reconciledState = moreRestrictiveState(
          snapshot.state,
          redisState
        );

        if (reconciledState === redisState) continue;

        await redisStore.setState(
          snapshot.name,
          reconciledState,
          reconciledState === CircuitState.OPEN ? snapshot.ttl : undefined
        );
      } catch {
        this.recordRedisFailure(true);
        return;
      }
    }
  }
}

function moreRestrictiveState(
  left: CircuitState,
  right: CircuitState
): CircuitState {
  return stateRank(left) >= stateRank(right) ? left : right;
}

function stateRank(state: CircuitState): number {
  switch (state) {
    case CircuitState.OPEN:
      return 3;
    case CircuitState.HALF_OPEN:
      return 2;
    case CircuitState.CLOSED:
      return 1;
  }
}
