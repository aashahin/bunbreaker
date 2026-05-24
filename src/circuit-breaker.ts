import {
  CircuitState,
  CircuitOpenError,
  CapacityExceededError,
  BreakerTimeoutError,
  type BreakerConfig,
  type BreakerContext,
  type ClassifiedError,
} from "./types";
import type { StoreManager } from "./stores/store-manager";
import type { BreakerEventEmitter } from "./events/emitter";
import type { LocalEventQueue } from "./fallback/queue";
import { classifyError } from "./classification/error-classifier";
import {
  executeWithRetry,
  buildRetryContext,
  type RetryAttemptContext,
} from "./retry";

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

const DEFAULT_QUEUE_MAX_PENDING = 10_000;
const DEFAULT_QUEUE_MAX_PAYLOAD_BYTES = 256 * 1024;
const DEFAULT_QUEUE_PENDING_TTL_SECS = 604_800;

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
  private readonly _config: BreakerConfig;
  private _publicConfig: Readonly<BreakerConfig>;
  private readonly store: StoreManager;
  private readonly emitter: BreakerEventEmitter;
  private readonly queue: LocalEventQueue | null;
  private readonly errorClassifierFn: (err: unknown) => ClassifiedError;
  private readonly isPercentageMode: boolean;
  private readonly assertActive: () => void;
  private enabled: boolean;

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
    queue: LocalEventQueue | null = null,
    assertActive: () => void = () => {}
  ) {
    this.name = name;
    this._config = cloneBreakerConfig(config);
    this.enabled = config.enabled !== false;
    this._publicConfig = freezeBreakerConfig({
      ...this._config,
      enabled: this.enabled,
    });
    this.store = store;
    this.emitter = emitter;
    this.queue = queue;
    this.assertActive = assertActive;
    this.errorClassifierFn = this._config.errorClassifier ?? classifyError;

    // ── Config validation ─────────────────────────────────────────────
    const hasAbsolute = this._config.failureThreshold !== undefined;
    const hasPercentage = this._config.percentageThreshold !== undefined;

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

    if (hasPercentage && this._config.volumeThreshold === undefined) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": percentageThreshold requires volumeThreshold`
      );
    }

    if (
      hasAbsolute &&
      !isPositiveFiniteInteger(this._config.failureThreshold)
    ) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": failureThreshold must be > 0 and an integer (got ${this._config.failureThreshold})`
      );
    }

    if (
      hasPercentage &&
      (
        !Number.isFinite(this._config.percentageThreshold) ||
        this._config.percentageThreshold! < 0 ||
        this._config.percentageThreshold! > 100
      )
    ) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": percentageThreshold must be 0–100 (got ${this._config.percentageThreshold})`
      );
    }

    if (hasPercentage && !isPositiveFiniteInteger(this._config.volumeThreshold)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": volumeThreshold must be > 0 and an integer (got ${this._config.volumeThreshold})`
      );
    }

    if (!isPositiveFiniteInteger(this._config.timeoutMs)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": timeoutMs must be > 0 and an integer (got ${this._config.timeoutMs})`
      );
    }

    if (!isPositiveFiniteInteger(this._config.windowSecs)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": windowSecs must be > 0 and an integer (got ${this._config.windowSecs})`
      );
    }

    if (!isPositiveFiniteInteger(this._config.resetTimeoutSecs)) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": resetTimeoutSecs must be > 0 and an integer (got ${this._config.resetTimeoutSecs})`
      );
    }

    if (
      this._config.capacity !== undefined &&
      !isPositiveFiniteInteger(this._config.capacity)
    ) {
      throw new Error(
        `[bunbreaker] Breaker "${name}": capacity must be > 0 and an integer (got ${this._config.capacity})`
      );
    }

    validateQueueConfig(name, this._config);

    if (this._config.retry) {
      validateRetryConfig(name, this._config.retry);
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
  get config(): Readonly<BreakerConfig> {
    return this._publicConfig;
  }

  async execute<T>(fn: () => Promise<T>, payload?: unknown): Promise<T> {
    this.assertActive();

    // When disabled, skip all wrapping — call fn() directly through the guard.
    // This avoids applying raceWithTimeout when the breaker is turned off.
    if (!this.isEnabled) {
      return this._executeGuarded(fn, payload);
    }

    const baseFn = (retryAttempt?: RetryAttemptContext) =>
      this.raceWithTimeout(
        fn,
        this.timeoutForAttempt(this._config.timeoutMs, retryAttempt)
      );

    const execFn = this._config.retry && this._config.retry.retries > 0
      ? () => {
          const retryCtx = buildRetryContext(
            this._config.retry!,
            (err) =>
              err instanceof BreakerTimeoutError
                ? false
                : this.errorClassifierFn(err).shouldRetry
          );
          // Track retries for diagnostics
          const originalOnRetry = retryCtx.onRetry;
          retryCtx.onRetry = (err, attempt, retriesLeft) => {
            this.recordRetryAttempt();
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
    this.assertActive();

    // When disabled, skip timeout wrapping — pass a never-aborting signal.
    if (!this.isEnabled) {
      return this._executeGuarded(
        () => fn(new AbortController().signal),
        payload,
        errorClassifier
      );
    }

    // Wrap fn with AbortController-based timeout. Each call is independent.
    const wrappedFn = (retryAttempt?: RetryAttemptContext): Promise<T> => {
      const controller = new AbortController();
      const timeoutMs = this.timeoutForAttempt(
        timeoutMsOverride ?? this._config.timeoutMs,
        retryAttempt
      );

      return this.raceAbortableWithTimeout(
        () => fn(controller.signal),
        controller,
        timeoutMs
      );
    };

    // Build the retry-aware wrapper if configured
    const classifier = errorClassifier ?? this.errorClassifierFn;
    const execFn = this._config.retry && this._config.retry.retries > 0
      ? () => {
          const retryCtx = buildRetryContext(
            this._config.retry!,
            (err) => classifier(err).shouldRetry
          );
          const originalOnRetry = retryCtx.onRetry;
          retryCtx.onRetry = (err, attempt, retriesLeft) => {
            this.recordRetryAttempt();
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
    this.assertActive();
    return this._executeGuarded(fn, payload, errorClassifier);
  }

  /**
   * Get the current circuit state.
   */
  async getState(): Promise<CircuitState> {
    this.assertActive();
    return this.store.getState(this.name);
  }

  /**
   * Get diagnostics stats for this breaker.
   */
  getStats(): BreakerStats {
    return { ...this._stats };
  }

  /**
   * Toggle this breaker at runtime without rebuilding the instance.
   */
  setEnabled(enabled: boolean): void {
    this.enabled = enabled;
    this._publicConfig = freezeBreakerConfig({
      ...this._config,
      enabled: this.enabled,
    });
  }

  /**
   * @internal Record a retry attempt performed by a helper that owns its
   * retry loop, such as fetchWithBreaker().
   */
  recordRetryAttempt(): void {
    this._stats.retryCount++;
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
    if (this._config.capacity !== undefined && this.inflight >= this._config.capacity) {
      // No need to read state from store — capacity rejection is state-independent.
      return this.handleCapacityExceeded(payload);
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
        await this.store.incrementSuccess(this.name, this._config.windowSecs);
      }

      if (state === CircuitState.HALF_OPEN) {
        // Trial succeeded → transition to CLOSED
        this.trialInProgress = false;
        const transitioned = await this.transitionTo(
          CircuitState.CLOSED,
          CircuitState.HALF_OPEN
        );
        if (transitioned) {
          await this.store.resetFailures(this.name);
        }
      }

      return result;
    } catch (err) {
      // Track timeout stats
      if (isTimeoutLikeError(err)) {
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
        this._config.windowSecs
      );

      // If HALF_OPEN trial failed → back to OPEN (only if shouldTrip)
      if (state === CircuitState.HALF_OPEN) {
        this.trialInProgress = false;
        if (shouldTrip) {
          await this.transitionTo(CircuitState.OPEN, CircuitState.HALF_OPEN);
        }
        throw this.mapError(err, state);
      }

      // Check threshold — only trip if shouldTrip is true
      if (shouldTrip) {
        const shouldOpen = await this.checkThreshold(failures);
        if (shouldOpen) {
          const transitioned = await this.transitionTo(
            CircuitState.OPEN,
            CircuitState.CLOSED
          );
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
        this._config.windowSecs
      );
      const total = counts.failures + counts.successes;

      if (total < this._config.volumeThreshold!) {
        return false; // Not enough traffic to evaluate
      }

      const errorPercentage = (counts.failures / total) * 100;
      return errorPercentage >= this._config.percentageThreshold!;
    }

    // Absolute mode
    return failures >= this._config.failureThreshold!;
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
      this._config.queueOnOpen !== false
    ) {
      try {
        this.queue.enqueue(this.name, payload, {
          maxPending: this._config.queueMaxPending,
          maxPayloadBytes: this._config.queueMaxPayloadBytes,
          pendingTtlSecs: this._config.queuePendingTtlSecs,
        });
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

    if (this._config.fallback) {
      // Fire-and-forget — don't block the fallback response
      void this.emitter.emit({
        type: "fallback",
        name: this.name,
        ts: Date.now(),
      });
      return this._config.fallback(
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
   * Handle requests rejected by the local capacity semaphore.
   */
  private async handleCapacityExceeded<T>(payload?: unknown): Promise<T> {
    this._stats.rejectCount++;
    const error = new CapacityExceededError(this.name, this._config.capacity!);

    void this.emitter.emit({
      type: "capacity_rejected",
      name: this.name,
      capacity: this._config.capacity!,
      ts: Date.now(),
    });

    if (this._config.fallback) {
      void this.emitter.emit({
        type: "fallback",
        name: this.name,
        ts: Date.now(),
      });
      return this._config.fallback(error, payload) as Promise<T>;
    }

    throw this.mapError(error, CircuitState.CLOSED);
  }

  /**
   * Transition the circuit to a new state.
   */
  private async transitionTo(
    newState: CircuitState,
    expectedState?: CircuitState
  ): Promise<boolean> {
    const ttl =
      newState === CircuitState.OPEN
        ? this._config.resetTimeoutSecs
        : undefined;

    const transitioned = await this.store.setState(
      this.name,
      newState,
      ttl,
      expectedState
    );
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
    if (!this._config.errorMapper) {
      return err instanceof Error ? err : new Error(String(err));
    }

    const context: BreakerContext = {
      name: this.name,
      state: currentState,
      config: this.config,
    };

    try {
      return this._config.errorMapper(err, context);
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
  private raceWithTimeout<T>(
    fn: () => Promise<T>,
    timeoutMs: number = this._config.timeoutMs
  ): Promise<T> {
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

  private raceAbortableWithTimeout<T>(
    fn: () => Promise<T>,
    controller: AbortController,
    timeoutMs: number
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          controller.abort();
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

  private timeoutForAttempt(
    baseTimeoutMs: number,
    retryAttempt?: RetryAttemptContext
  ): number {
    if (
      !retryAttempt ||
      retryAttempt.remainingTimeMs === Infinity
    ) {
      return baseTimeoutMs;
    }

    return Math.max(
      1,
      Math.min(baseTimeoutMs, Math.floor(retryAttempt.remainingTimeMs))
    );
  }

  private get isEnabled(): boolean {
    return this.enabled;
  }
}

function isPositiveFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

function isPositiveFiniteInteger(value: unknown): value is number {
  return isPositiveFiniteNumber(value) && Number.isInteger(value);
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
    !isPositiveFiniteInteger(retry.minTimeoutMs)
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.minTimeoutMs must be > 0 and an integer (got ${retry.minTimeoutMs})`
    );
  }

  if (
    retry.maxTimeoutMs !== undefined &&
    !isPositiveFiniteInteger(retry.maxTimeoutMs)
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.maxTimeoutMs must be > 0 and an integer (got ${retry.maxTimeoutMs})`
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
    !isPositiveFiniteInteger(retry.maxRetryTimeMs)
  ) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": retry.maxRetryTimeMs must be > 0 and an integer (got ${retry.maxRetryTimeMs})`
    );
  }
}

function validateQueueConfig(name: string, config: BreakerConfig): void {
  validateOptionalNonNegativeInteger(
    name,
    "queueMaxPending",
    config.queueMaxPending
  );
  validateOptionalNonNegativeInteger(
    name,
    "queueMaxPayloadBytes",
    config.queueMaxPayloadBytes
  );
  validateOptionalNonNegativeInteger(
    name,
    "queuePendingTtlSecs",
    config.queuePendingTtlSecs
  );
}

function validateOptionalNonNegativeInteger(
  name: string,
  field: string,
  value: unknown
): void {
  if (value === undefined) return;
  if (!Number.isInteger(value) || (value as number) < 0) {
    throw new Error(
      `[bunbreaker] Breaker "${name}": ${field} must be an integer >= 0 (got ${value})`
    );
  }
}

function cloneBreakerConfig(config: BreakerConfig): BreakerConfig {
  return {
    ...config,
    retry: config.retry ? { ...config.retry } : undefined,
  };
}

function freezeBreakerConfig(config: BreakerConfig): Readonly<BreakerConfig> {
  if (config.retry) {
    Object.freeze(config.retry);
  }
  return Object.freeze(config);
}

function isTimeoutLikeError(err: unknown): boolean {
  return (
    err instanceof BreakerTimeoutError ||
    (err instanceof Error && err.name === "RetryBudgetExceededError")
  );
}
