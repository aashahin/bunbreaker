import type { CircuitState } from "../types";

/**
 * Window counts for percentage-based thresholding.
 */
export interface WindowCounts {
  failures: number;
  successes: number;
}

export interface StateReadOptions {
  /**
   * Allow stores to transition an expired OPEN state to HALF_OPEN while reading.
   * Defaults to true.
   */
  allowAutoHalfOpen?: boolean;
}

/**
 * Contract for all circuit breaker state stores.
 *
 * All stores (Redis, SQLite, Memory) implement this interface.
 * The StoreManager wraps them and handles automatic failover.
 */
export interface BreakerStore {
  /**
   * Get the current circuit state.
   * Returns CLOSED if no state has been recorded yet.
   */
  getState(name: string, options?: StateReadOptions): Promise<CircuitState>;

  /**
   * Set the circuit state, optionally with a TTL (in seconds).
   * TTL is used for automatic OPEN → HALF_OPEN transition.
   */
  setState(
    name: string,
    state: CircuitState,
    ttl?: number,
    expectedState?: CircuitState
  ): Promise<boolean>;

  /**
   * Increment the failure count and return the new count within the window.
   * Redis uses a sliding window (sorted set).
   * SQLite/Memory use a fixed (tumbling) window.
   */
  incrementFailure(name: string, windowSecs: number): Promise<number>;

  /**
   * Increment the success count within the window (for percentage mode).
   */
  incrementSuccess(name: string, windowSecs: number): Promise<void>;

  /**
   * Get failure and success counts within the current window.
   * Used for percentage-based threshold calculation.
   */
  getWindowCounts(name: string, windowSecs: number): Promise<WindowCounts>;

  /**
   * Reset the failure count to zero (called on circuit close / success).
   */
  resetFailures(name: string): Promise<void>;
}
