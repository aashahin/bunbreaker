import { CircuitState } from "../types";
import type { BreakerStore, WindowCounts } from "./store.interface";

interface MemoryEntry {
  state: CircuitState;
  cachedAt: number;
  resetAt: number | null;
  updatedAt: number;
}

interface CountWindow {
  count: number;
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
  private readonly ttlMs: number;

  constructor(ttlMs: number = 7000) {
    this.ttlMs = ttlMs;
  }

  async getState(name: string): Promise<CircuitState> {
    const entry = this.states.get(name);
    if (!entry) {
      // No state ever recorded — CLOSED is the correct default
      return CircuitState.CLOSED;
    }

    if (
      entry.state === CircuitState.OPEN &&
      entry.resetAt !== null &&
      Date.now() >= entry.resetAt
    ) {
      entry.state = CircuitState.HALF_OPEN;
      entry.resetAt = null;
      entry.cachedAt = Date.now();
      entry.updatedAt = entry.cachedAt;
      return CircuitState.HALF_OPEN;
    }

    // Return the last known state even if expired.
    // When used as the last-resort fallback (both Redis and SQLite down),
    // returning the stale state is safer than defaulting to CLOSED — an
    // OPEN circuit should stay OPEN, not silently accept requests.
    return entry.state;
  }

  async setState(name: string, state: CircuitState, ttl?: number): Promise<boolean> {
    const updatedAt = Date.now();
    const resetAt =
      state === CircuitState.OPEN && ttl && ttl > 0
        ? updatedAt + ttl * 1000
        : null;

    this.states.set(name, { state, resetAt, updatedAt, cachedAt: updatedAt });
    return true;
  }

  async incrementFailure(name: string, windowSecs: number): Promise<number> {
    const now = Date.now();
    const windowMs = windowSecs * 1000;
    const entry = this.failures.get(name);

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
  }

  async incrementSuccess(name: string, windowSecs: number): Promise<void> {
    const now = Date.now();
    const windowMs = windowSecs * 1000;
    const entry = this.successes.get(name);

    if (!entry || now - entry.windowStart > windowMs) {
      this.successes.set(name, { count: 1, windowStart: now });
      return;
    }

    entry.count++;
  }

  async getWindowCounts(name: string, windowSecs: number): Promise<WindowCounts> {
    const now = Date.now();
    const windowMs = windowSecs * 1000;

    const failureEntry = this.failures.get(name);
    const failures = failureEntry && (now - failureEntry.windowStart <= windowMs)
      ? failureEntry.count
      : 0;

    const successEntry = this.successes.get(name);
    const successes = successEntry && (now - successEntry.windowStart <= windowMs)
      ? successEntry.count
      : 0;

    return { failures, successes };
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
    updatedAt: number = Date.now()
  ): void {
    const existing = this.states.get(name);
    if (existing && existing.updatedAt > updatedAt) return;

    this.states.set(name, {
      state,
      resetAt,
      updatedAt,
      cachedAt: Date.now(),
    });
  }

  /**
   * Check if a cached entry exists and is still valid.
   */
  hasFreshEntry(name: string): boolean {
    const entry = this.states.get(name);
    if (!entry) return false;
    if (
      entry.state === CircuitState.OPEN &&
      entry.resetAt !== null &&
      Date.now() >= entry.resetAt
    ) {
      return false;
    }
    return Date.now() - entry.cachedAt <= this.ttlMs;
  }
}
