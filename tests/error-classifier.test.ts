import { describe, test, expect } from "bun:test";
import { classifyError } from "../src/classification/error-classifier";

describe("Error Classifier", () => {
  describe("HTTP status codes", () => {
    test("should count 5xx errors", () => {
      for (const status of [500, 502, 503, 504]) {
        const err = new Error("server error");
        (err as any).status = status;
        const result = classifyError(err);
        expect(result.shouldCount).toBe(true);
        expect(result.shouldRetry).toBe(true);
      }
    });

    test("should count 429 Too Many Requests", () => {
      const err = new Error("rate limited");
      (err as any).status = 429;
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });

    test("should NOT count 4xx client errors (except 429)", () => {
      for (const status of [400, 401, 403, 404, 422]) {
        const err = new Error("client error");
        (err as any).status = status;
        const result = classifyError(err);
        expect(result.shouldCount).toBe(false);
        expect(result.shouldRetry).toBe(false);
      }
    });

    test("should handle statusCode property", () => {
      const err = new Error("internal error");
      (err as any).statusCode = 503;
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });
  });

  describe("Network errors", () => {
    test("should count TypeError with fetch message", () => {
      const err = new TypeError("fetch failed");
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });

    test("should count ECONNREFUSED errors", () => {
      const err = new Error("Connection refused");
      (err as any).code = "ECONNREFUSED";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });

    test("should count ETIMEDOUT errors", () => {
      const err = new Error("Timed out");
      (err as any).code = "ETIMEDOUT";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });
  });

  describe("Domain errors", () => {
    test("should NOT count ValidationError", () => {
      const err = new Error("Invalid input");
      err.name = "ValidationError";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(false);
      expect(result.shouldRetry).toBe(false);
    });

    test("should NOT count NotFoundError", () => {
      const err = new Error("Not found");
      err.name = "NotFoundError";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(false);
      expect(result.shouldRetry).toBe(false);
    });
  });

  describe("Timeout errors", () => {
    test("should count TimeoutError", () => {
      const err = new Error("Timeout");
      err.name = "TimeoutError";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });

    test("should count BreakerTimeoutError", () => {
      const err = new Error("Timeout");
      err.name = "BreakerTimeoutError";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(true);
    });

    test("should count RetryBudgetExceededError without retrying", () => {
      const err = new Error("Retry budget exhausted");
      err.name = "RetryBudgetExceededError";
      const result = classifyError(err);
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(false);
    });
  });

  describe("Unknown errors", () => {
    test("should count unknown errors but not retry", () => {
      const result = classifyError(new Error("something unexpected"));
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(false);
    });

    test("should handle non-Error values", () => {
      const result = classifyError("string error");
      expect(result.shouldCount).toBe(true);
      expect(result.shouldRetry).toBe(false);
    });
  });
});
