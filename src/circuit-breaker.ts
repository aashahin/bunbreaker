import {
  CircuitState,
  CircuitOpenError,
  BreakerTimeoutError,
  type BreakerConfig,
  type BreakerContext,
  type ClassifiedError,
} from "./types";
import type { StoreManager } from "./stores/store-manager";
import type { BreakerEventEmitter } from "./events/emitter";
import type { LocalEventQueue } from "./fallback/queue";
import { classifyError } from "./classification/error-classifier";
import { executeWithRetry, buildRetryContext } from "./retry";

// ─── Diagnostics Stats ─────────────────────────────────────────────────────

export interface BreakerStats {
  createdAt: number;
  lastUsedAt?: number;
  useCount: number;
  successCount: number;
  failureCount: number;
  rejectCount: number;
  timeoutCount: number;
  retryCount: number;
  lastOpenedAt?: number;
  lastClosedAt?: number;
}

type ErrorClassifier = NonNullable<BreakerConfig["errorClassifier"]>;

/**
 * Core circuit breaker state machine.
 *
 * States: CLOSED → OPEN → HALF_OPEN → CLOSED
 *
 * Wraps function execution with timeout race, error classification,
 * failure counting, state transitions, fallback, and optional retry.
 *
 * HALF_OPEN concurrency: only the first request is treated as the trial.
 * All subsequent concurrent requests during HALF_OPEN are routed to fallback
 * or rejected — they do not wait for the trial to complete.
 */
export class CircuitBreaker {
  public readonly name: string;
  public readonly config: BreakerConfig;
  private readonly store: StoreManager;
  private readonly emitter: BreakerEventEmitter;
  private readonly queue: LocalEventQueue | null;
  private readonly errorClassifierFn: (err: unknown) => ClassifiedError;
  private readonly isPercentageMode: boolean;
  private readonly isEnabled: boolean;

  // HALF_OPEN trial slot — only one request at a time.
  // NOTE: This is a per-process guarantee, not distributed. In multi-instance
  // deployments, each instance independently manages its own trial slot.
  // A distributed trial slot would require a Redis-based atomic flag (SET NX EX),
  // which adds latency to the hot path and is deferred to a future version.
  private trialInProgress = false;

  // ── Capacity semaphore ──────────────────────────────────────────────────
  // Tracks the number of currently executing operations. When `config.capacity`
  // is set, new requests are rejected if inflight >= capacity.
  private inflight = 0;

  // ── Diagnostics counters ────────────────────────────────────────────────
  private readonly _stats: BreakerStats = {
    createdAt: Date.now(),
    useCount: 0,
    successCount: 0,
    failureCount: 0,
    rejectCount: 0,
    timeoutCount: 0,
    retryCount: 0,
  };

  constructor(
    name: string,
    config: BreakerConfig,
    store: StoreManager,
    emitter: BreakerEventEmitter,
    queue: LocalEventQueue | null = null
  ) {
    this.name = name;
    this.config = config;
    this.store = store;
    this.emitter = emitter;
    this.queue = queue;
    this.errorClassifierFn = config.errorClassifier ?? classifyError;
    this.isEnabled = config.enabled !== false;

    // ── Config validation ─────────────────────────────────────────────
    const hasAbsolute = config.failureThreshold !== undefined;
    const hasPercentage = config.percentageThreshold !== undefined;

    if (!hasAbsolute && !hasPercentage) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": must set either failureThreshold or percentageThreshold`
      );
    }

    if (hasAbsolute && hasPercentage) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": set either failureThreshold or percentageThreshold, not both`
      );
    }

    if (hasPercentage && config.volumeThreshold === undefined) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": percentageThreshold requires volumeThreshold`
      );
    }

    if (
      hasAbsolute &&
      !isPositiveFiniteNumber(config.failureThreshold)
    ) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": failureThreshold must be > 0 (got ${config.failureThreshold})`
      );
    }

    if (
      hasPercentage &&
      (
        !Number.isFinite(config.percentageThreshold) ||
        config.percentageThreshold! < 0 ||
        config.percentageThreshold! > 100
      )
    ) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": percentageThreshold must be 0–100 (got ${config.percentageThreshold})`
      );
    }

    if (hasPercentage && !isPositiveFiniteNumber(config.volumeThreshold)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": volumeThreshold must be > 0 (got ${config.volumeThreshold})`
      );
    }

    if (!isPositiveFiniteNumber(config.timeoutMs)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": timeoutMs must be > 0 (got ${config.timeoutMs})`
      );
    }

    if (!isPositiveFiniteNumber(config.windowSecs)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": windowSecs must be > 0 (got ${config.windowSecs})`
      );
    }

    if (!isPositiveFiniteNumber(config.resetTimeoutSecs)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": resetTimeoutSecs must be > 0 (got ${config.resetTimeoutSecs})`
      );
    }

    if (
      config.capacity !== undefined &&
      !isPositiveFiniteNumber(config.capacity)
    ) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": capacity must be > 0 (got ${config.capacity})`
      );
    }

    if (config.retry) {
      validateRetryConfig(name, config.retry);
    }

    this.isPercentageMode = hasPercentage;
  }

  /**
   * Execute a function wrapped by the circuit breaker.
   *
   * - OPEN: executes fallback or throws CircuitOpenError
   * - HALF_OPEN: allows one trial request, others go to fallback
   * - CLOSED: normal execution with failure counting
   *
   * When `config.retry` is set, each attempt is individually timed out,
   * and only the final error (after all retries) counts toward the breaker.
   */
  async execute<T>(fn: () => Promise<T>, payload?: unknown): Promise<T> {
    // When disabled, skip all wrapping — call fn() directly through the guard.
    // This avoids applying raceWithTimeout when the breaker is turned off.
    if (!this.isEnabled) {
      return this._executeGuarded(fn, payload);
    }

    const baseFn = () => this.raceWithTimeout(fn);

    const execFn = this.config.retry && this.config.retry.retries > 0
      ? () => {
          const retryCtx = buildRetryContext(
            this.config.retry!,
            (err) => this.errorClassifierFn(err).shouldRetry
          );
          // Track retries for diagnostics
          const originalOnRetry = retryCtx.onRetry;
          retryCtx.onRetry = (err, attempt, retriesLeft) => {
            this._stats.retryCount++;
            originalOnRetry?.(err, attempt, retriesLeft);
          };
          return executeWithRetry(baseFn, retryCtx);
        }
      : baseFn;

    return this._executeGuarded(execFn, payload);
  }

  /**
   * Execute a function with an AbortSignal that fires on timeout.
   *
   * Unlike `execute()`, the function receives an `AbortSignal` that is
   * aborted when the timeout expires. This allows the function to cancel
   * in-flight work (e.g., fetch requests, streams) instead of just
   * racing against a timer.
   *
   * Each call creates its own AbortController — no shared mutable state.
   */
  async executeWithAbort<T>(
    fn: (signal: AbortSignal) => Promise<T>,
    payload?: unknown,
    errorClassifier?: ErrorClassifier,
    timeoutMsOverride?: number
  ): Promise<T> {
    // When disabled, skip timeout wrapping — pass a never-aborting signal.
    if (!this.isEnabled) {
      return this._executeGuarded(
        () => fn(new AbortController().signal),
        payload,
        errorClassifier
      );
    }

    // Wrap fn with AbortController-based timeout. Each call is independent.
    const wrappedFn = (): Promise<T> => {
      const controller = new AbortController();
      let timedOut = false;
      const timeoutMs = timeoutMsOverride ?? this.config.timeoutMs;

      const timer = setTimeout(() => {
        timedOut = true;
        controller.abort();
      }, timeoutMs);

      return fn(controller.signal)
        .then((result) => {
          clearTimeout(timer);
          // Guard: if the timer already fired but fn() resolved anyway
          // (e.g., the function ignored the abort signal), treat as timeout.
          if (timedOut) {
            throw new BreakerTimeoutError(timeoutMs);
          }
          return result;
        })
        .catch((err) => {
          clearTimeout(timer);
          if (timedOut) {
            throw new BreakerTimeoutError(timeoutMs);
          }
          throw err;
        });
    };

    // Build the retry-aware wrapper if configured
    const classifier = errorClassifier ?? this.errorClassifierFn;
    const execFn = this.config.retry && this.config.retry.retries > 0
      ? () => {
          const retryCtx = buildRetryContext(
            this.config.retry!,
            (err) => classifier(err).shouldRetry
          );
          const originalOnRetry = retryCtx.onRetry;
          retryCtx.onRetry = (err, attempt, retriesLeft) => {
            this._stats.retryCount++;
            originalOnRetry?.(err, attempt, retriesLeft);
          };
          // Each retry attempt calls wrappedFn() which creates a fresh
          // AbortController — so per-attempt timeout is correct.
          return executeWithRetry(wrappedFn, retryCtx);
        }
      : wrappedFn;

    // Delegate to _executeGuarded directly — no raceWithTimeout needed,
    // the AbortController handles timeout.
    return this._executeGuarded(execFn, payload, errorClassifier);
  }

  /**
   * Execute with circuit breaker state management but WITHOUT adding a timeout.
   *
   * Use this when the caller manages its own per-attempt timeout (e.g.,
   * `fetchWithBreaker` where each attempt creates its own AbortController).
   * The breaker still checks state, counts failures, and manages transitions
   * — it just doesn't race the function against a timer.
   *
   * This prevents the double-timeout issue where the breaker's outer timeout
   * kills a retry sequence before all attempts have been tried.
   */
  async executeSelfTimed<T>(
    fn: () => Promise<T>,
    payload?: unknown,
    errorClassifier?: ErrorClassifier
  ): Promise<T> {
    return this._executeGuarded(fn, payload, errorClassifier);
  }

  /**
   * Get the current circuit state.
   */
  async getState(): Promise<CircuitState> {
    return this.store.getState(this.name);
  }

  /**
   * Get diagnostics stats for this breaker.
   */
  getStats(): BreakerStats {
    return { ...this._stats };
  }

  // ─── Core Execution ───────────────────────────────────────────────────

  /**
   * Guarded entry point: handles the `enabled` bypass and `capacity` semaphore,
   * then delegates to `_coreExecute` for the actual circuit breaker logic.
   */
  private async _executeGuarded<T>(
    fn: () => Promise<T>,
    payload?: unknown,
    errorClassifier?: ErrorClassifier
  ): Promise<T> {
    // ── Enabled bypass ─────────────────────────────────────────────────
    // When disabled, pass straight through with no breaker logic at all.
    // Stats are still tracked for observability.
    if (!this.isEnabled) {
      this._stats.useCount++;
      this._stats.lastUsedAt = Date.now();
      try {
        const result = await fn();
        this._stats.successCount++;
        return result;
      } catch (err) {
        this._stats.failureCount++;
        if (err instanceof BreakerTimeoutError) {
          this._stats.timeoutCount++;
        }
        throw err;
      }
    }

    // ── Capacity check ─────────────────────────────────────────────────
    // Reject immediately if we're at capacity — even if the circuit is CLOSED.
    // This prevents overwhelming a slow upstream with unbounded concurrency.
    if (this.config.capacity !== undefined && this.inflight >= this.config.capacity) {
      // No need to read state from store — capacity rejection is state-independent.
      // Pass the actual state as CLOSED since this is a concurrency limit, not a circuit trip.
      return this.handleOpen(CircuitState.CLOSED, payload, false);
    }

    this.inflight++;
    try {
      return await this._coreExecute(fn, payload, errorClassifier);
    } finally {
      this.inflight--;
    }
  }

  /**
   * Core execution logic shared by execute(), executeWithAbort(), and executeSelfTimed().
   *
   * This method handles: state checking, HALF_OPEN trial slot management,
   * error classification, failure counting, threshold checking, and
   * state transitions.
   *
   * The `fn` parameter is already wrapped with timeout and/or retry
   * by the calling method — this method doesn't touch timeout logic.
   */
  private async _coreExecute<T>(
    fn: () => Promise<T>,
    payload?: unknown,
    errorClassifier?: ErrorClassifier
  ): Promise<T> {
    this._stats.useCount++;
    this._stats.lastUsedAt = Date.now();

    const state = await this.store.getState(this.name);

    // ── OPEN ──────────────────────────────────────────────────────────
    if (state === CircuitState.OPEN) {
      return this.handleOpen(state, payload);
    }

    // ── HALF_OPEN ─────────────────────────────────────────────────────
    if (state === CircuitState.HALF_OPEN) {
      if (this.trialInProgress) {
        // Trial slot already taken — fallback or reject
        return this.handleOpen(state, payload);
      }
      // Take the trial slot
      this.trialInProgress = true;
    }

    // ── Execute ───────────────────────────────────────────────────────
    try {
      const result = await fn();

      // Success
      this._stats.successCount++;

      // Track success for percentage-based thresholding.
      // Also track in absolute mode for diagnostics accuracy.
      if (state === CircuitState.CLOSED) {
        await this.store.incrementSuccess(this.name, this.config.windowSecs);
      }

      if (state === CircuitState.HALF_OPEN) {
        // Trial succeeded → transition to CLOSED
        this.trialInProgress = false;
        const transitioned = await this.transitionTo(CircuitState.CLOSED);
        if (transitioned) {
          await this.store.resetFailures(this.name);
        }
      }

      return result;
    } catch (err) {
      // Track timeout stats
      if (err instanceof BreakerTimeoutError) {
        this._stats.timeoutCount++;
      }

      // Classify the error
      const classifier = errorClassifier ?? this.errorClassifierFn;
      const classification = classifier(err);
      const shouldTrip = classification.shouldTrip ?? classification.shouldCount;

      if (!classification.shouldCount) {
        // Error does not count toward threshold — emit and rethrow.
        // IMPORTANT: Reset trial slot BEFORE returning, otherwise
        // the trial slot is permanently locked (C3 fix).
        if (state === CircuitState.HALF_OPEN) {
          this.trialInProgress = false;
        }
        // Fire-and-forget — don't block the error rethrow
        void this.emitter.emit({
          type: "ignored_error",
          name: this.name,
          reason:
            err instanceof Error
              ? err.message
              : String(err),
          ts: Date.now(),
        });
        throw err;
      }

      // Increment failure count
      this._stats.failureCount++;
      const failures = await this.store.incrementFailure(
        this.name,
        this.config.windowSecs
      );

      // If HALF_OPEN trial failed → back to OPEN (only if shouldTrip)
      if (state === CircuitState.HALF_OPEN) {
        this.trialInProgress = false;
        if (shouldTrip) {
          await this.transitionTo(CircuitState.OPEN);
        }
        throw this.mapError(err, state);
      }

      // Check threshold — only trip if shouldTrip is true
      if (shouldTrip) {
        const shouldOpen = await this.checkThreshold(failures);
        if (shouldOpen) {
          const transitioned = await this.transitionTo(CircuitState.OPEN);
          // Fire-and-forget — event handlers (e.g., Telegram alerts)
          // should not block the error response to the caller.
          if (transitioned) {
            void this.emitter.emit({
              type: "opened",
              name: this.name,
              failures,
              ts: Date.now(),
            });
          }
        }
      }

      throw this.mapError(err, state);
    }
  }

  // ─── Private Methods ──────────────────────────────────────────────────

  /**
   * Check whether the circuit should trip based on the configured threshold mode.
   *
   * - Absolute mode: failures >= failureThreshold
   * - Percentage mode: total >= volumeThreshold AND (failures/total)*100 >= percentageThreshold
   */
  private async checkThreshold(failures: number): Promise<boolean> {
    if (this.isPercentageMode) {
      const counts = await this.store.getWindowCounts(
        this.name,
        this.config.windowSecs
      );
      const total = counts.failures + counts.successes;

      if (total < this.config.volumeThreshold!) {
        return false; // Not enough traffic to evaluate
      }

      const errorPercentage = (counts.failures / total) * 100;
      return errorPercentage >= this.config.percentageThreshold!;
    }

    // Absolute mode
    return failures >= this.config.failureThreshold!;
  }

  /**
   * Handle requests when circuit is OPEN.
   */
  private async handleOpen<T>(
    currentState: CircuitState,
    payload?: unknown,
    shouldQueuePayload: boolean = true
  ): Promise<T> {
    this._stats.rejectCount++;

    if (
      payload !== undefined &&
      shouldQueuePayload &&
      this.queue &&
      this.config.queueOnOpen !== false
    ) {
      try {
        this.queue.enqueue(this.name, payload);
      } catch (err) {
        // Fire-and-forget — queue errors are non-critical
        void this.emitter.emit({
          type: "queue_error",
          name: this.name,
          reason: err instanceof Error ? err.message : String(err),
          ts: Date.now(),
        });
      }
    }

    if (this.config.fallback) {
      // Fire-and-forget — don't block the fallback response
      void this.emitter.emit({
        type: "fallback",
        name: this.name,
        ts: Date.now(),
      });
      return this.config.fallback(
        new CircuitOpenError(this.name),
        payload
      ) as Promise<T>;
    }

    // Fire-and-forget — don't block the error response
    void this.emitter.emit({
      type: "rejected",
      name: this.name,
      ts: Date.now(),
    });
    throw this.mapError(new CircuitOpenError(this.name), currentState);
  }

  /**
   * Transition the circuit to a new state.
   */
  private async transitionTo(newState: CircuitState): Promise<boolean> {
    const ttl =
      newState === CircuitState.OPEN
        ? this.config.resetTimeoutSecs
        : undefined;

    const transitioned = await this.store.setState(this.name, newState, ttl);
    if (!transitioned) return false;

    // Track transition timestamps for diagnostics
    if (newState === CircuitState.OPEN) {
      this._stats.lastOpenedAt = Date.now();
    } else if (newState === CircuitState.CLOSED) {
      this._stats.lastClosedAt = Date.now();
    }

    // Log to SQLite audit
    try {
      const sqliteStore = this.store.getSQLiteStore();
      const layer = this.store.getStoreHealth().currentLayer;
      sqliteStore.logEvent(this.name, newState, undefined, layer);
    } catch {
      // Audit failures should not break the protected caller.
    }

    // Emit transition event — fire-and-forget
    if (newState === CircuitState.CLOSED) {
      void this.emitter.emit({
        type: "closed",
        name: this.name,
        ts: Date.now(),
      });
    } else if (newState === CircuitState.HALF_OPEN) {
      void this.emitter.emit({
        type: "half_open",
        name: this.name,
        ts: Date.now(),
      });
    }
    // OPEN event is emitted by the caller with failure count
    return true;
  }

  /**
   * Map an error through the optional errorMapper, or return as-is.
   */
  private mapError(err: unknown, currentState: CircuitState): Error {
    if (!this.config.errorMapper) {
      return err instanceof Error ? err : new Error(String(err));
    }

    const context: BreakerContext = {
      name: this.name,
      state: currentState,
      config: this.config,
    };

    try {
      return this.config.errorMapper(err, context);
    } catch {
      // If the mapper itself throws, return the original error
      return err instanceof Error ? err : new Error(String(err));
    }
  }

  /**
   * Race the function against a timeout.
   *
   * The timer is always cleared regardless of which side wins the race.
   * If the timeout fires, the fn() promise is still running but its result
   * is silently discarded (resolve/reject on a settled promise is a no-op).
   */
  private raceWithTimeout<T>(fn: () => Promise<T>): Promise<T> {
    const { timeoutMs } = this.config;

    return new Promise<T>((resolve, reject) => {
      let settled = false;

      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          reject(new BreakerTimeoutError(timeoutMs));
        }
      }, timeoutMs);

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
}

function isPositiveFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

function validateRetryConfig(
  name: string,
  retry: NonNullable<BreakerConfig["retry"]>
): void {
  if (
    !Number.isInteger(retry.retries) ||
    retry.retries < 0
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.retries must be an integer >= 0 (got ${retry.retries})`
    );
  }

  if (retry.factor !== undefined && !isPositiveFiniteNumber(retry.factor)) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.factor must be > 0 (got ${retry.factor})`
    );
  }

  if (
    retry.minTimeoutMs !== undefined &&
    !isPositiveFiniteNumber(retry.minTimeoutMs)
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.minTimeoutMs must be > 0 (got ${retry.minTimeoutMs})`
    );
  }

  if (
    retry.maxTimeoutMs !== undefined &&
    !isPositiveFiniteNumber(retry.maxTimeoutMs)
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.maxTimeoutMs must be > 0 (got ${retry.maxTimeoutMs})`
    );
  }

  if (
    retry.minTimeoutMs !== undefined &&
    retry.maxTimeoutMs !== undefined &&
    retry.maxTimeoutMs < retry.minTimeoutMs
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.maxTimeoutMs must be >= retry.minTimeoutMs`
    );
  }

  if (
    retry.maxRetryTimeMs !== undefined &&
    !isPositiveFiniteNumber(retry.maxRetryTimeMs)
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.maxRetryTimeMs must be > 0 (got ${retry.maxRetryTimeMs})`
    );
  }
}
