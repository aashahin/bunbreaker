import { CircuitState } from "../types";
import type { BreakerStore, StateReadOptions, WindowCounts } from "./store.interface";

interface MemoryEntry {
  state: CircuitState;
  cachedAt: number;
  resetAt: number | null;
  updatedAt: number;
  source: "local" | "redis";
  redisVersion: number | null;
}

interface CountWindow {
  count: number;
  windowStart: number;
}

interface RequestWindow {
  failures: number;
  successes: number;
  windowStart: number;
}

/**
 * In-memory store — last-resort fallback and read cache.
 *
 * Kept in sync with Redis via Pub/Sub (fast path, ~1ms).
 * TTL expiry self-heals missed broadcasts (slow path, ≤7s).
 * Cleared on process restart.
 */
export class MemoryStore implements BreakerStore {
  private readonly states = new Map<string, MemoryEntry>();
  private readonly failures = new Map<string, CountWindow>();
  private readonly successes = new Map<string, CountWindow>();
  private readonly requestWindows = new Map<string, RequestWindow>();
  private readonly ttlMs: number;

  constructor(ttlMs: number = 7000) {
    this.ttlMs = ttlMs;
  }

  async getState(
    name: string,
    options: StateReadOptions = {}
  ): Promise<CircuitState> {
    return this.getStateSync(name, options);
  }

  getStateSnapshot(
    name: string,
    options: StateReadOptions = {}
  ): { state: CircuitState; resetAt: number | null } | null {
    if (!this.states.has(name)) return null;

    return {
      state: this.getStateSync(name, options),
      resetAt: this.states.get(name)?.resetAt ?? null,
    };
  }

  private getStateSync(
    name: string,
    options: StateReadOptions = {}
  ): CircuitState {
    const entry = this.states.get(name);
    if (!entry) {
      // No state ever recorded — CLOSED is the correct default
      return CircuitState.CLOSED;
    }

    if (
      options.allowAutoHalfOpen !== false &&
      entry.state === CircuitState.OPEN &&
      entry.resetAt !== null &&
      Date.now() >= entry.resetAt
    ) {
      entry.state = CircuitState.HALF_OPEN;
      entry.resetAt = null;
      entry.cachedAt = Date.now();
      entry.updatedAt = entry.cachedAt;
      entry.source = "local";
      entry.redisVersion = null;
      return CircuitState.HALF_OPEN;
    }

    // Return the last known state even if expired.
    // When used as the last-resort fallback (both Redis and SQLite down),
    // returning the stale state is safer than defaulting to CLOSED — an
    // OPEN circuit should stay OPEN, not silently accept requests.
    return entry.state;
  }

  async setState(
    name: string,
    state: CircuitState,
    ttl?: number,
    expectedState?: CircuitState
  ): Promise<boolean> {
      if (expectedState !== undefined) {
      const currentState = this.getStateSync(name);
      if (currentState !== expectedState) {
        return false;
      }
    }

    const updatedAt = Date.now();
    const resetAt =
      state === CircuitState.OPEN && ttl && ttl > 0
        ? updatedAt + ttl * 1000
        : null;

    this.states.set(name, {
      state,
      resetAt,
      updatedAt,
      cachedAt: updatedAt,
      source: "local",
      redisVersion: null,
    });
    return true;
  }

  async incrementFailure(name: string, windowSecs: number): Promise<number> {
    const now = Date.now();
    const windowMs = windowSecs * 1000;
    const entry = this.failures.get(name);

    this.incrementRequestWindow(name, windowSecs, "failure");

    if (!entry || now - entry.windowStart > windowMs) {
      // Window expired — start new window
      this.failures.set(name, { count: 1, windowStart: now });
      return 1;
    }

    entry.count++;
    return entry.count;
  }

  async resetFailures(name: string): Promise<void> {
    this.failures.delete(name);
    this.successes.delete(name);
    this.requestWindows.delete(name);
  }

  async incrementSuccess(name: string, windowSecs: number): Promise<void> {
    const now = Date.now();
    const windowMs = windowSecs * 1000;
    const entry = this.successes.get(name);

    this.incrementRequestWindow(name, windowSecs, "success");

    if (!entry || now - entry.windowStart > windowMs) {
      this.successes.set(name, { count: 1, windowStart: now });
      return;
    }

    entry.count++;
  }

  async getWindowCounts(name: string, windowSecs: number): Promise<WindowCounts> {
    const now = Date.now();
    const windowMs = windowSecs * 1000;
    const requestEntry = this.requestWindows.get(name);

    if (!requestEntry || now - requestEntry.windowStart > windowMs) {
      return { failures: 0, successes: 0 };
    }

    return {
      failures: requestEntry.failures,
      successes: requestEntry.successes,
    };
  }

  /**
   * Invalidate the cached state for a circuit (called by Pub/Sub handler).
   */
  invalidate(name: string): void {
    this.states.delete(name);
  }

  /**
   * Update the cache directly (called by Pub/Sub handler or StoreManager refresh).
   */
  updateCache(
    name: string,
    state: CircuitState,
    resetAt: number | null = null,
    updatedAt: number = Date.now(),
    source: "local" | "redis" = "local"
  ): void {
    const existing = this.states.get(name);
    if (existing && existing.updatedAt > updatedAt) return;

    this.states.set(name, {
      state,
      resetAt,
      updatedAt,
      cachedAt: Date.now(),
      source,
      redisVersion: source === "redis" ? updatedAt : null,
    });
  }

  /**
   * Return the Redis state version represented by a fresh cache entry, if any.
   */
  getRedisVersion(name: string): number | null {
    const entry = this.states.get(name);
    if (!entry || entry.source !== "redis") return null;
    return entry.redisVersion;
  }

  /**
   * Check if a cached entry exists and is still valid.
   */
  hasFreshEntry(
    name: string,
    options: StateReadOptions = {}
  ): boolean {
    const entry = this.states.get(name);
    if (!entry) return false;
    if (
      options.allowAutoHalfOpen !== false &&
      entry.state === CircuitState.OPEN &&
      entry.resetAt !== null &&
      Date.now() >= entry.resetAt
    ) {
      return false;
    }
    return Date.now() - entry.cachedAt <= this.ttlMs;
  }

  private incrementRequestWindow(
    name: string,
    windowSecs: number,
    kind: "failure" | "success"
  ): void {
    const now = Date.now();
    const windowMs = windowSecs * 1000;
    const entry = this.requestWindows.get(name);

    if (!entry || now - entry.windowStart > windowMs) {
      this.requestWindows.set(name, {
        failures: kind === "failure" ? 1 : 0,
        successes: kind === "success" ? 1 : 0,
        windowStart: now,
      });
      return;
    }

    if (kind === "failure") {
      entry.failures++;
    } else {
      entry.successes++;
    }
  }
}
