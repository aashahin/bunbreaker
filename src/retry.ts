/**
 * Pure retry execution engine — no circuit breaker dependency.
 *
 * Implements exponential backoff with jitter:
 *   delay = clamp(minTimeoutMs * factor^attempt, minTimeoutMs, maxTimeoutMs)
 *   ±25% jitter to prevent thundering herd
 *
 * Respects a total wall-clock budget (maxRetryTimeMs).
 * Each attempt is the caller's responsibility to timeout (via raceWithTimeout).
 */

const DEFAULT_FACTOR = 2;
const DEFAULT_MIN_TIMEOUT_MS = 250;
const DEFAULT_MAX_TIMEOUT_MS = 5_000;
const JITTER_RANGE = 0.25;

export interface RetryContext {
  retries: number;
  factor: number;
  minTimeoutMs: number;
  maxTimeoutMs: number;
  maxRetryTimeMs: number;
  shouldRetry: (error: unknown) => boolean;
  onRetry?: (error: unknown, attempt: number, retriesLeft: number) => void;
}

/**
 * Build a RetryContext from partial retry config + a fallback shouldRetry.
 * The retry config's shouldRetry takes precedence over the classifier's.
 */
export function buildRetryContext(
  config: {
    retries: number;
    factor?: number;
    minTimeoutMs?: number;
    maxTimeoutMs?: number;
    maxRetryTimeMs?: number;
    shouldRetry?: (error: unknown) => boolean;
    onRetry?: (error: unknown, attempt: number, retriesLeft: number) => void;
  },
  classifierShouldRetry: (error: unknown) => boolean
): RetryContext {
  return {
    retries: config.retries,
    factor: config.factor ?? DEFAULT_FACTOR,
    minTimeoutMs: config.minTimeoutMs ?? DEFAULT_MIN_TIMEOUT_MS,
    maxTimeoutMs: config.maxTimeoutMs ?? DEFAULT_MAX_TIMEOUT_MS,
    maxRetryTimeMs: config.maxRetryTimeMs ?? Infinity,
    shouldRetry: config.shouldRetry ?? classifierShouldRetry,
    onRetry: config.onRetry,
  };
}

/**
 * Execute a function with retry logic.
 *
 * - Each attempt calls `fn()` (caller is responsible for per-attempt timeout)
 * - On failure, checks `shouldRetry` before retrying
 * - Computes exponential backoff delay with ±25% jitter
 * - Respects `maxRetryTimeMs` as total wall-clock budget
 * - Calls `onRetry` on each failed attempt for observability
 *
 * Returns the result of the first successful attempt, or throws
 * the last error after all retries are exhausted.
 */
export async function executeWithRetry<T>(
  fn: () => Promise<T>,
  ctx: RetryContext
): Promise<T> {
  const startTime = Date.now();
  let lastError: unknown;

  for (let attempt = 0; attempt <= ctx.retries; attempt++) {
    try {
      return await fn();
    } catch (err) {
      lastError = err;
      const retriesLeft = ctx.retries - attempt;

      // No more retries
      if (retriesLeft <= 0) {
        break;
      }

      // Check if the error is retryable
      if (!ctx.shouldRetry(err)) {
        break;
      }

      // Check total time budget
      const elapsed = Date.now() - startTime;
      if (ctx.maxRetryTimeMs !== Infinity && elapsed >= ctx.maxRetryTimeMs) {
        break;
      }

      // Notify observer
      if (ctx.onRetry) {
        try {
          ctx.onRetry(err, attempt + 1, retriesLeft);
        } catch {
          // onRetry failures never block retry logic
        }
      }

      // Compute backoff delay with jitter
      const baseDelay = Math.min(
        ctx.maxTimeoutMs,
        ctx.minTimeoutMs * Math.pow(ctx.factor, attempt)
      );
      const jitter = baseDelay * JITTER_RANGE * (2 * Math.random() - 1);
      const delay = Math.max(0, Math.round(baseDelay + jitter));

      // Don't delay if it would exceed the time budget
      if (ctx.maxRetryTimeMs !== Infinity) {
        const remainingBudget = ctx.maxRetryTimeMs - (Date.now() - startTime);
        if (delay > remainingBudget) {
          break;
        }
      }

      await sleep(delay);
    }
  }

  throw lastError;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
