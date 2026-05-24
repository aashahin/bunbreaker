// ─── Circuit States ─────────────────────────────────────────────────────────

export enum CircuitState {
  /** Normal operation. Failures are counted. */
  CLOSED = "CLOSED",
  /** All requests rejected immediately. Fallback executes. */
  OPEN = "OPEN",
  /** One trial request allowed. Success → CLOSED. Failure → OPEN. */
  HALF_OPEN = "HALF_OPEN",
}

// ─── Error Classification ───────────────────────────────────────────────────

export interface ClassifiedError {
  /** Whether this error should count toward the failure threshold. */
  shouldCount: boolean;
  /** Whether the operation is safe to retry. */
  shouldRetry: boolean;
  /**
   * Whether this error should trigger the circuit to OPEN when the threshold
   * is reached. Defaults to `shouldCount` when omitted.
   *
   * Use this to express: "count for health metrics, but don't trip the circuit"
   * or vice versa (e.g., payment mutations that shouldn't retry but should
   * still contribute to circuit health).
   */
  shouldTrip?: boolean;
}

// ─── Retry Configuration ────────────────────────────────────────────────────

export interface RetryConfig {
  /** Number of retry attempts (0 = no retries). */
  retries: number;
  /** Exponential backoff factor (default: 2). */
  factor?: number;
  /** Minimum delay between retries in ms (default: 250). */
  minTimeoutMs?: number;
  /** Maximum delay between retries in ms (default: 5000). */
  maxTimeoutMs?: number;
  /**
   * Maximum total wall-clock time for all retries in ms.
   * This is a hard budget: an in-flight attempt is stopped from the caller's
   * perspective once the budget is exhausted.
   */
  maxRetryTimeMs?: number;
  /**
   * Override per-error retryability. When provided, takes precedence
   * over the error classifier's `shouldRetry`.
   */
  shouldRetry?: (error: unknown) => boolean;
  /** Called on each failed attempt (for logging / telemetry). */
  onRetry?: (error: unknown, attempt: number, retriesLeft: number) => void;
}

// ─── Error Mapping ──────────────────────────────────────────────────────────

export interface BreakerContext {
  /** Circuit breaker name. */
  name: string;
  /** Current circuit state at the time of the error. */
  state: CircuitState;
  /** The breaker configuration. */
  config: BreakerConfig;
}

/**
 * Map breaker errors to application-specific errors before throwing.
 *
 * Example: map CircuitOpenError → ThirdPartyCircuitOpenError
 */
export type ErrorMapper = (error: unknown, context: BreakerContext) => Error;

// ─── Breaker Configuration ──────────────────────────────────────────────────

export interface BreakerConfig {
  /**
   * ABSOLUTE MODE: Open after this many counted failures within `windowSecs`.
   * Uses a sliding window (sorted set) when Redis is available,
   * or a fixed window when only SQLite/Memory is active.
   *
   * Use this OR `percentageThreshold`, not both.
   */
  failureThreshold?: number;

  /**
   * PERCENTAGE MODE: Open when error percentage exceeds this within `windowSecs`.
   * Requires `volumeThreshold` to also be set.
   * Value is 0–100 (e.g., 50 = 50% error rate).
   *
   * Use this OR `failureThreshold`, not both.
   */
  percentageThreshold?: number;

  /**
   * Minimum number of requests in the window before percentage check activates.
   * Only used with `percentageThreshold`. Prevents tripping on low traffic.
   */
  volumeThreshold?: number;

  /** Sliding/fixed window duration in seconds. */
  windowSecs: number;

  /** Seconds to wait in OPEN before trying HALF_OPEN. */
  resetTimeoutSecs: number;

  /** Max milliseconds to wait for fn() before counting as a timeout failure. */
  timeoutMs: number;

  /**
   * Maximum number of concurrent in-flight executions.
   * When the limit is reached, new requests are rejected immediately
   * (via fallback or CircuitOpenError) — even if the circuit is CLOSED.
   *
   * This prevents overwhelming a slow or degraded upstream service.
   * Equivalent to Opossum's `capacity` option.
   */
  capacity?: number;

  /**
   * Whether the circuit breaker is active. When `false`, all calls pass
   * straight through to the wrapped function with no circuit breaker
   * logic applied (no state checks, no failure counting, no timeout racing).
   *
   * Useful as a runtime kill-switch controllable via environment variables.
   * Defaults to `true`.
   */
  enabled?: boolean;

  /** Optional: override default error classification logic. */
  errorClassifier?: (err: unknown) => ClassifiedError;

  /** Optional: called when circuit is OPEN instead of throwing. */
  fallback?: (err: unknown, payload?: unknown) => Promise<unknown>;

  /**
   * Whether to persist the `payload` argument to the local fallback queue when
   * the circuit is OPEN. Defaults to true when createBreaker() wires a queue.
   */
  queueOnOpen?: boolean;

  /**
   * Maximum pending fallback-queue rows for this breaker. Defaults to 10_000.
   * Set to 0 to disable queue capacity protection for this breaker.
   */
  queueMaxPending?: number;

  /**
   * Maximum serialized payload size in bytes before the payload is rejected
   * from the fallback queue. Defaults to 262_144 bytes (256 KiB).
   * Set to 0 to disable payload-size protection for this breaker.
   */
  queueMaxPayloadBytes?: number;

  /**
   * Maximum age for pending fallback-queue rows before they are purged on the
   * next enqueue attempt. Defaults to 604_800 seconds (7 days).
   * Set to 0 to disable pending-row expiry.
   */
  queuePendingTtlSecs?: number;

  /** Optional: retry configuration. When set, execute() retries before surfacing failure. */
  retry?: RetryConfig;

  /** Optional: map breaker errors to application-specific errors before throwing. */
  errorMapper?: ErrorMapper;
}

// ─── SQLite Configuration ───────────────────────────────────────────────────

export interface SQLiteConfig {
  /** Path to the SQLite database file. */
  path: string;

  /**
   * Seconds to retain audit transition events before deletion (default: 30 days = 2_592_000).
   * Set to 0 to retain audit events forever.
   */
  auditRetentionSecs?: number;

  /** Seconds to retain delivered events before deletion (default: 7 days = 604_800). */
  deliveredRetentionSecs?: number;

  /** Seconds to retain dead events before deletion (default: 30 days = 2_592_000). */
  deadRetentionSecs?: number;

  /** Whether to run the purge job automatically (default: true). */
  autoPurge?: boolean;

  /** Cron expression for purge job — UTC (default: "0 3 * * *"). */
  purgeSchedule?: string;
}

export type CreateBreakerSQLiteConfig = Omit<SQLiteConfig, "path"> & {
  /** Path to the SQLite database file (default: "./bunbreaker.db"). */
  path?: string;

  /**
   * Allow startup to continue with in-memory SQLite if the configured path fails.
   * Defaults to false so production deployments do not silently lose persistence.
   */
  allowInMemoryFallback?: boolean;
};

// ─── Health Probe Configuration ─────────────────────────────────────────────

export interface ProbeConfig {
  /** GET endpoint to check. */
  url: string;

  /** Expected HTTP status (default: 200). */
  expectedStatus?: number;

  /** Timeout in milliseconds (default: 3000). */
  timeoutMs?: number;

  /**
   * When true, a registered probe gates OPEN → HALF_OPEN recovery: the circuit
   * stays OPEN after resetTimeoutSecs until the probe succeeds. Defaults to true.
   */
  gateHalfOpen?: boolean;
}

// ─── Event Replayer Configuration ───────────────────────────────────────────

export interface ReplayerConfig {
  /** Number of events to process per batch (default: 50). */
  batchSize: number;

  /** Milliseconds to wait between batches (default: 1000). */
  batchDelayMs: number;

  /** Maximum random delay in ms before starting replay (default: 5000). */
  maxJitterMs: number;

  /** Seconds before the distributed lock expires (default: 30). */
  lockTtlSecs: number;

  /**
   * Maximum milliseconds to wait for one replay handler invocation.
   * Defaults to 30_000. Set to 0 to disable the handler timeout.
   */
  handlerTimeoutMs: number;
}

// ─── Create Breaker Configuration ───────────────────────────────────────────

export interface CreateBreakerConfig {
  /** Redis connection URL. Omit to use SQLite/Memory only. */
  redisUrl?: string;

  /**
   * Namespace prefix for Redis keys and Pub/Sub channel.
   * Defaults to "bunbreaker". Set this when sharing Redis across apps,
   * environments, or tenants.
   */
  redisKeyPrefix?: string;

  /**
   * Interval in milliseconds for retrying Redis initialization after startup
   * failure. Defaults to 30_000. Set to 0 to disable startup reconnect.
   */
  redisReconnectIntervalMs?: number;

  /** SQLite store configuration. */
  sqlite?: CreateBreakerSQLiteConfig;

  /** Cron expression for health probes — UTC (default: "* * * * *"). */
  probeSchedule?: string;

  /** TTL for MemoryStore cache entries in ms (default: 7000). */
  memoryCacheTtlMs?: number;
}

// ─── Events ─────────────────────────────────────────────────────────────────

export type BreakerEvent =
  | { type: "opened"; name: string; failures: number; ts: number }
  | { type: "closed"; name: string; ts: number }
  | { type: "half_open"; name: string; ts: number }
  | { type: "rejected"; name: string; ts: number }
  | { type: "capacity_rejected"; name: string; capacity: number; ts: number }
  | { type: "fallback"; name: string; ts: number }
  | { type: "ignored_error"; name: string; reason: string; ts: number }
  | { type: "queue_error"; name: string; reason: string; ts: number }
  | { type: "queue_purge_warning"; name: string; deadCount: number; ts: number };

export type BreakerEventType = BreakerEvent["type"];

// ─── Store Health ───────────────────────────────────────────────────────────

export interface StoreHealth {
  currentLayer: "redis" | "sqlite" | "memory";
  redis: {
    open: boolean;
    failures: number;
    recoversAt: number | null;
  };
}

// ─── Custom Errors ──────────────────────────────────────────────────────────

export class CircuitOpenError extends Error {
  public readonly circuitName: string;

  constructor(name: string) {
    super(`Circuit "${name}" is OPEN — request rejected`);
    this.name = "CircuitOpenError";
    this.circuitName = name;
  }
}

export class CapacityExceededError extends Error {
  public readonly circuitName: string;
  public readonly capacity: number;

  constructor(name: string, capacity: number) {
    super(`Circuit "${name}" capacity exceeded (${capacity} in flight)`);
    this.name = "CapacityExceededError";
    this.circuitName = name;
    this.capacity = capacity;
  }
}

export class BreakerTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Operation timed out after ${timeoutMs}ms`);
    this.name = "BreakerTimeoutError";
  }
}

export class BunbreakerShutdownError extends Error {
  constructor() {
    super("bunbreaker instance has been shut down");
    this.name = "BunbreakerShutdownError";
  }
}
