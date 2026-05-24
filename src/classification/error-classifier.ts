import type { ClassifiedError } from "../types";

/**
 * Default error classifier for circuit breaker failure counting.
 *
 * Only transient server-side errors count toward the threshold.
 * Client errors (4xx except 429) and domain/validation errors are excluded.
 */
export function classifyError(err: unknown): ClassifiedError {
  // Handle HTTP Response objects (from fetch)
  if (err instanceof Response) {
    return classifyHttpStatus(err.status);
  }

  // Handle errors with a status/statusCode property
  if (err && typeof err === "object") {
    const status =
      (err as Record<string, unknown>).status ??
      (err as Record<string, unknown>).statusCode;

    if (typeof status === "number") {
      return classifyHttpStatus(status);
    }

    // Handle specific error types
    const name = (err as Error).name;
    const message = (err as Error).message ?? "";

    // Timeout errors — always count
    if (
      name === "TimeoutError" ||
      name === "AbortError" ||
      err instanceof DOMException
    ) {
      return { shouldCount: true, shouldRetry: true };
    }

    // BreakerTimeoutError — our own timeout
    if (name === "BreakerTimeoutError") {
      return { shouldCount: true, shouldRetry: true };
    }

    // RetryBudgetExceededError — total retry budget is exhausted.
    if (name === "RetryBudgetExceededError") {
      return { shouldCount: true, shouldRetry: false };
    }

    // TypeError from fetch (network failures)
    if (err instanceof TypeError && isFetchError(message)) {
      return { shouldCount: true, shouldRetry: true };
    }

    // Validation / Not Found — domain errors, don't count
    if (name === "ValidationError" || name === "NotFoundError") {
      return { shouldCount: false, shouldRetry: false };
    }

    // Network errors (ECONNREFUSED, ECONNRESET, ENOTFOUND, etc.)
    const code = (err as Record<string, unknown>).code;
    if (typeof code === "string" && isNetworkErrorCode(code)) {
      return { shouldCount: true, shouldRetry: true };
    }
  }

  // Unknown errors — count but don't retry
  return { shouldCount: true, shouldRetry: false };
}

function classifyHttpStatus(status: number): ClassifiedError {
  // 429 Too Many Requests — rate limited, count and retry
  if (status === 429) {
    return { shouldCount: true, shouldRetry: true };
  }

  // 5xx Server errors — transient, count and retry
  if (status >= 500 && status < 600) {
    return { shouldCount: true, shouldRetry: true };
  }

  // 4xx Client errors (except 429) — not transient, don't count
  if (status >= 400 && status < 500) {
    return { shouldCount: false, shouldRetry: false };
  }

  // Everything else (1xx, 2xx, 3xx) — success range, don't count
  return { shouldCount: false, shouldRetry: false };
}

function isFetchError(message: string): boolean {
  const fetchPatterns = [
    "fetch failed",
    "unable to connect",
    "network",
    "dns",
    "ECONNREFUSED",
    "ECONNRESET",
    "ENOTFOUND",
    "ETIMEDOUT",
  ];
  const lower = message.toLowerCase();
  return fetchPatterns.some((p) => lower.includes(p.toLowerCase()));
}

function isNetworkErrorCode(code: string): boolean {
  return [
    "ECONNREFUSED",
    "ECONNRESET",
    "ENOTFOUND",
    "ETIMEDOUT",
    "EPIPE",
    "EHOSTUNREACH",
    "EAI_AGAIN",
  ].includes(code);
}
