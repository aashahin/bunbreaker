/**
 * Pure retry execution engine — no circuit breaker dependency.
 *
 * Implements exponential backoff with jitter:
 *   delay = clamp(minTimeoutMs * factor^attempt, minTimeoutMs, maxTimeoutMs)
 *   ±25% jitter to prevent thundering herd
 *
 * Respects a hard total wall-clock budget (maxRetryTimeMs).
 * Each attempt is raced against the remaining retry budget. Callers may also
 * use the attempt context to apply a shorter per-attempt timeout.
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

export interface RetryAttemptContext {
  attempt: number;
  remainingTimeMs: number;
}

export class RetryBudgetExceededError extends Error {
  public readonly maxRetryTimeMs: number;

  constructor(maxRetryTimeMs: number) {
    super(`Retry budget exceeded after ${maxRetryTimeMs}ms`);
    this.name = "RetryBudgetExceededError";
    this.maxRetryTimeMs = maxRetryTimeMs;
  }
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
 * - Each attempt calls `fn()` with the remaining retry budget
 * - On failure, checks `shouldRetry` before retrying
 * - Computes exponential backoff delay with ±25% jitter
 * - Respects `maxRetryTimeMs` as a hard total wall-clock budget
 * - Calls `onRetry` on each failed attempt for observability
 *
 * Returns the result of the first successful attempt, or throws
 * the last error after all retries are exhausted.
 */
export async function executeWithRetry<T>(
  fn: (context: RetryAttemptContext) => Promise<T>,
  ctx: RetryContext
): Promise<T> {
  const startTime = Date.now();
  let lastError: unknown;

  for (let attempt = 0; attempt <= ctx.retries; attempt++) {
    const remainingTimeMs = getRemainingBudgetMs(ctx, startTime);
    if (remainingTimeMs <= 0) {
      throw lastError instanceof Error
        ? lastError
        : new RetryBudgetExceededError(ctx.maxRetryTimeMs);
    }

    try {
      return await raceAttempt(
        fn({ attempt, remainingTimeMs }),
        remainingTimeMs,
        ctx.maxRetryTimeMs
      );
    } catch (err) {
      lastError = err;
      const retriesLeft = ctx.retries - attempt;

      if (err instanceof RetryBudgetExceededError) {
        break;
      }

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

function getRemainingBudgetMs(ctx: RetryContext, startTime: number): number {
  if (ctx.maxRetryTimeMs === Infinity) return Infinity;
  return ctx.maxRetryTimeMs - (Date.now() - startTime);
}

function raceAttempt<T>(
  operation: Promise<T>,
  remainingTimeMs: number,
  maxRetryTimeMs: number
): Promise<T> {
  if (remainingTimeMs === Infinity) return operation;

  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        reject(new RetryBudgetExceededError(maxRetryTimeMs));
      }
    }, Math.max(0, remainingTimeMs));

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

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
