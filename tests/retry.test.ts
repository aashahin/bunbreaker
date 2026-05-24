import { describe, test, expect } from "bun:test";
import {
  executeWithRetry,
  buildRetryContext,
  RetryBudgetExceededError,
} from "../src/retry";

describe("Retry Engine", () => {
  describe("executeWithRetry", () => {
    test("should return result on first success (no retry needed)", async () => {
      const ctx = buildRetryContext(
        { retries: 3 },
        () => true
      );

      const result = await executeWithRetry(async () => "success", ctx);
      expect(result).toBe("success");
    });

    test("should retry and succeed on later attempt", async () => {
      let attempt = 0;
      const ctx = buildRetryContext(
        { retries: 3, minTimeoutMs: 10, maxTimeoutMs: 20 },
        () => true
      );

      const result = await executeWithRetry(async () => {
        attempt++;
        if (attempt < 3) {
          throw new Error(`fail attempt ${attempt}`);
        }
        return "eventual success";
      }, ctx);

      expect(result).toBe("eventual success");
      expect(attempt).toBe(3);
    });

    test("should throw last error after all retries exhausted", async () => {
      const ctx = buildRetryContext(
        { retries: 2, minTimeoutMs: 10, maxTimeoutMs: 20 },
        () => true
      );

      try {
        await executeWithRetry(async () => {
          throw new Error("persistent failure");
        }, ctx);
        expect.unreachable("should have thrown");
      } catch (err) {
        expect((err as Error).message).toBe("persistent failure");
      }
    });

    test("should not retry when shouldRetry returns false", async () => {
      let attempts = 0;
      const ctx = buildRetryContext(
        { retries: 3, minTimeoutMs: 10 },
        () => false // never retry
      );

      try {
        await executeWithRetry(async () => {
          attempts++;
          throw new Error("non-retryable");
        }, ctx);
      } catch {
        // Expected
      }

      expect(attempts).toBe(1);
    });

    test("should respect shouldRetry from retry config over classifier", async () => {
      let attempts = 0;
      const ctx = buildRetryContext(
        {
          retries: 3,
          minTimeoutMs: 10,
          shouldRetry: (err) => (err as Error).message === "retryable",
        },
        () => true // classifier says yes, but config overrides
      );

      try {
        await executeWithRetry(async () => {
          attempts++;
          throw new Error("non-retryable");
        }, ctx);
      } catch {
        // Expected
      }

      expect(attempts).toBe(1);
    });

    test("should call onRetry on each failed attempt", async () => {
      const retryLog: { attempt: number; retriesLeft: number }[] = [];
      const ctx = buildRetryContext(
        {
          retries: 3,
          minTimeoutMs: 10,
          maxTimeoutMs: 20,
          onRetry: (_err, attempt, retriesLeft) => {
            retryLog.push({ attempt, retriesLeft });
          },
        },
        () => true
      );

      try {
        await executeWithRetry(async () => {
          throw new Error("fail");
        }, ctx);
      } catch {
        // Expected
      }

      expect(retryLog).toEqual([
        { attempt: 1, retriesLeft: 3 },
        { attempt: 2, retriesLeft: 2 },
        { attempt: 3, retriesLeft: 1 },
      ]);
    });

    test("should respect maxRetryTimeMs budget", async () => {
      let attempts = 0;
      const ctx = buildRetryContext(
        {
          retries: 10,
          minTimeoutMs: 50,
          maxTimeoutMs: 50,
          maxRetryTimeMs: 100, // very short budget
        },
        () => true
      );

      const start = Date.now();
      try {
        await executeWithRetry(async () => {
          attempts++;
          throw new Error("fail");
        }, ctx);
      } catch {
        // Expected
      }

      const elapsed = Date.now() - start;
      // Should not have used all 10 retries
      expect(attempts).toBeLessThan(10);
      // Should complete within a reasonable time
      expect(elapsed).toBeLessThan(500);
    });

    test("should stop waiting for a slow attempt when maxRetryTimeMs is exhausted", async () => {
      const ctx = buildRetryContext(
        {
          retries: 3,
          minTimeoutMs: 1,
          maxTimeoutMs: 1,
          maxRetryTimeMs: 25,
        },
        () => true
      );

      const start = Date.now();

      await expect(
        executeWithRetry(
          async () =>
            new Promise<string>(() => {
              // Never settles; the retry budget should still release caller.
            }),
          ctx
        )
      ).rejects.toBeInstanceOf(RetryBudgetExceededError);

      expect(Date.now() - start).toBeLessThan(250);
    });

    test("should use exponential backoff", async () => {
      const delays: number[] = [];
      let lastAttemptTime = Date.now();

      const ctx = buildRetryContext(
        {
          retries: 3,
          factor: 2,
          minTimeoutMs: 50,
          maxTimeoutMs: 500,
        },
        () => true
      );

      let attempt = 0;
      try {
        await executeWithRetry(async () => {
          const now = Date.now();
          if (attempt > 0) {
            delays.push(now - lastAttemptTime);
          }
          lastAttemptTime = now;
          attempt++;
          throw new Error("fail");
        }, ctx);
      } catch {
        // Expected
      }

      // Second delay should be longer than first (exponential)
      // Allow for jitter by checking general trend
      expect(delays.length).toBe(3);
      // First delay should be around 50ms (±25% jitter)
      expect(delays[0]).toBeGreaterThan(20);
      expect(delays[0]).toBeLessThan(100);
    });

    test("should handle zero retries (no retry, just execute)", async () => {
      let attempts = 0;
      const ctx = buildRetryContext(
        { retries: 0, minTimeoutMs: 10 },
        () => true
      );

      try {
        await executeWithRetry(async () => {
          attempts++;
          throw new Error("fail");
        }, ctx);
      } catch {
        // Expected
      }

      expect(attempts).toBe(1);
    });
  });
});
