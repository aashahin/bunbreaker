import {
  BreakerTimeoutError,
  type ClassifiedError,
  type RetryConfig,
} from "./types";
import type { CircuitBreaker } from "./circuit-breaker";
import { classifyError } from "./classification/error-classifier";
import {
  executeWithRetry,
  buildRetryContext,
  type RetryAttemptContext,
} from "./retry";

// ─── Types ──────────────────────────────────────────────────────────────────

export interface FetchWithBreakerOptions {
  /**
   * Override the breaker's timeoutMs for this fetch.
   * When set, this timeout controls the AbortController — the underlying
   * TCP connection is actually cancelled, not just raced.
   */
  timeoutMs?: number;

  /**
   * Override retry config for this specific fetch.
   * When set, retries happen around the individual fetch (with abort on each attempt).
   * Each retry attempt gets its own AbortController and timeout.
   * This is independent of the breaker's own retry config.
   */
  retry?: RetryConfig;

  /** Custom error classifier for this fetch. */
  classifyError?: (err: unknown) => ClassifiedError;
}

// ─── fetchWithBreaker ───────────────────────────────────────────────────────

/**
 * Fetch with circuit breaker protection and proper request abort on timeout.
 *
 * Unlike `breaker.execute(() => fetch(...))`, this helper:
 * - Creates a per-attempt `AbortController` that cancels the TCP connection on timeout
 * - Combines with any user-provided `signal` in `init` via `AbortSignal.any()`
 * - Maps timeout aborts to `BreakerTimeoutError` (not raw `AbortError`)
 * - Classifies non-ok HTTP responses (e.g., 5xx) through the error classifier
 * - Supports per-fetch retry and error classification overrides
 *
 * When retries are configured, each retry attempt gets its own AbortController
 * and timeout — the timeout is per-attempt, not per-total-execution.
 *
 * ```ts
 * const response = await fetchWithBreaker(breaker, "https://api.example.com/charge", {
 *   method: "POST",
 *   body: JSON.stringify({ amount: 100 }),
 * });
 * ```
 */
export async function fetchWithBreaker(
  breaker: CircuitBreaker,
  input: string | URL | Request,
  init?: RequestInit,
  options?: FetchWithBreakerOptions
): Promise<Response> {
  if (breaker.config.enabled === false) {
    return breaker.execute(() => fetch(input, init));
  }

  const timeoutMs = options?.timeoutMs ?? breaker.config.timeoutMs;
  const classifierFn = options?.classifyError ?? classifyError;
  const userSignal = init?.signal;
  const classifyForBreaker = (err: unknown): ClassifiedError => {
    if (userSignal?.aborted && isAbortLike(err)) {
      return {
        shouldCount: false,
        shouldRetry: false,
        shouldTrip: false,
      };
    }

    return classifierFn(err);
  };

  /**
   * Build a single fetch attempt with its own AbortController + timeout.
   *
   * Each call creates a fresh AbortController, so retries get independent
   * timeouts. This avoids the single-timer problem where one timeout
   * covers all retry attempts.
   */
  const singleAttempt = async (
    retryAttempt?: RetryAttemptContext
  ): Promise<Response> => {
    const controller = new AbortController();
    let timedOut = false;
    const attemptTimeoutMs = timeoutForAttempt(timeoutMs, retryAttempt);

    const timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, attemptTimeoutMs);

    try {
      // Combine signals if the user provided one
      const combinedSignal = userSignal
        ? AbortSignal.any([userSignal, controller.signal])
        : controller.signal;

      const response = await fetch(input, {
        ...init,
        signal: combinedSignal,
      });

      clearTimeout(timer);

      // Guard: if timeout fired but fetch resolved anyway
      if (timedOut) {
        throw new BreakerTimeoutError(attemptTimeoutMs);
      }

      // Classify non-ok HTTP responses (e.g., 5xx).
      // Without this, a 500 response would be treated as a success by the breaker.
      if (!response.ok) {
        const classification = classifyForBreaker(response);
        if (classification.shouldCount) {
          // Throw the response so the breaker can classify and count it
          throw response;
        }
      }

      return response;
    } catch (err) {
      clearTimeout(timer);

      // If the breaker's timer aborted, convert to BreakerTimeoutError
      if (timedOut) {
        throw new BreakerTimeoutError(attemptTimeoutMs);
      }

      // If the user's signal was aborted, rethrow as-is
      if (init?.signal?.aborted) {
        throw err;
      }

      throw err;
    }
  };

  // If per-fetch retry is configured, wrap with retry.
  // Each retry attempt calls singleAttempt() which creates a fresh
  // AbortController — so per-attempt timeout is correct.
  if (options?.retry && options.retry.retries > 0) {
    const retryCtx = buildRetryContext(
      options.retry,
      (err) => classifyForBreaker(err).shouldRetry
    );
    const originalOnRetry = retryCtx.onRetry;
    retryCtx.onRetry = (err, attempt, retriesLeft) => {
      breaker.recordRetryAttempt();
      originalOnRetry?.(err, attempt, retriesLeft);
    };

    // Use executeSelfTimed() (not execute()) because singleAttempt already
    // manages its own per-attempt AbortController + timeout. Using execute()
    // would add an outer raceWithTimeout that covers the entire retry loop,
    // causing premature timeout when retries + backoff exceed breaker.timeoutMs.
    return breaker.executeSelfTimed(() => {
      return executeWithRetry(singleAttempt, retryCtx);
    }, undefined, classifyForBreaker);
  }

  // No per-fetch retry — use executeWithAbort for single-attempt abort support
  return breaker.executeWithAbort((signal) => {
    // For the non-retry case, we still need per-attempt behavior.
    // Use the breaker-provided signal combined with any user signal.
    const combinedSignal = userSignal
      ? AbortSignal.any([userSignal, signal])
      : signal;

    return (async () => {
      const response = await fetch(input, {
        ...init,
        signal: combinedSignal,
      });

      // Classify non-ok HTTP responses
      if (!response.ok) {
        const classification = classifyForBreaker(response);
        if (classification.shouldCount) {
          throw response;
        }
      }

      return response;
    })();
  }, undefined, classifyForBreaker, timeoutMs);
}

function timeoutForAttempt(
  baseTimeoutMs: number,
  retryAttempt?: RetryAttemptContext
): number {
  if (!retryAttempt || retryAttempt.remainingTimeMs === Infinity) {
    return baseTimeoutMs;
  }

  return Math.max(
    1,
    Math.min(baseTimeoutMs, Math.floor(retryAttempt.remainingTimeMs))
  );
}

function isAbortLike(err: unknown): boolean {
  if (err instanceof DOMException) return err.name === "AbortError";

  return (
    err instanceof Error &&
    (err.name === "AbortError" || err.name === "TimeoutError")
  );
}
