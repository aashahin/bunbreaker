import { describe, test, expect } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import { BreakerEventEmitter } from "../src/events/emitter";
import { BreakerTimeoutError, CircuitState } from "../src/types";
import type { BreakerConfig } from "../src/types";

function createTestSetup(configOverrides?: Partial<BreakerConfig>) {
  const memoryStore = new MemoryStore(7000);
  const sqliteStore = new SQLiteStore(":memory:");
  const storeManager = new StoreManager(null, sqliteStore, memoryStore);
  const emitter = new BreakerEventEmitter();

  const config: BreakerConfig = {
    failureThreshold: 3,
    windowSecs: 60,
    resetTimeoutSecs: 10,
    timeoutMs: 5000,
    ...configOverrides,
  };

  const breaker = new CircuitBreaker(
    "test-service",
    config,
    storeManager,
    emitter
  );

  return { breaker, storeManager, emitter };
}

describe("Retry integration", () => {
  test("should retry and succeed without tripping", async () => {
    let attempt = 0;
    const { breaker } = createTestSetup({
      failureThreshold: 3,
      timeoutMs: 5000,
      retry: {
        retries: 3,
        minTimeoutMs: 10,
        maxTimeoutMs: 20,
      },
    });

    const result = await breaker.execute(async () => {
      attempt++;
      if (attempt < 3) {
        const err = new Error("transient");
        (err as any).status = 500;
        throw err;
      }
      return "success after retries";
    });

    expect(result).toBe("success after retries");
    expect(attempt).toBe(3);

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.CLOSED);
  });

  test("should count only the final failure after retries exhausted", async () => {
    const { breaker } = createTestSetup({
      failureThreshold: 2,
      timeoutMs: 5000,
      retry: {
        retries: 2,
        minTimeoutMs: 10,
        maxTimeoutMs: 20,
      },
    });

    // First exhausted retry sequence = 1 breaker failure
    try {
      await breaker.execute(async () => {
        const err = new Error("server error");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    expect(await breaker.getState()).toBe(CircuitState.CLOSED);

    // Second exhausted retry sequence = 2nd breaker failure → OPEN
    try {
      await breaker.execute(async () => {
        const err = new Error("server error");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    expect(await breaker.getState()).toBe(CircuitState.OPEN);
  });

  test("should call onRetry for each retry attempt", async () => {
    const retryLog: number[] = [];
    const { breaker } = createTestSetup({
      failureThreshold: 5,
      timeoutMs: 5000,
      retry: {
        retries: 3,
        minTimeoutMs: 10,
        maxTimeoutMs: 20,
        onRetry: (_err, attempt) => {
          retryLog.push(attempt);
        },
      },
    });

    try {
      await breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    expect(retryLog).toEqual([1, 2, 3]);
  });

  test("should not retry when shouldRetry returns false", async () => {
    let attempts = 0;
    const { breaker } = createTestSetup({
      failureThreshold: 5,
      timeoutMs: 5000,
      retry: {
        retries: 3,
        minTimeoutMs: 10,
        shouldRetry: () => false,
      },
    });

    try {
      await breaker.execute(async () => {
        attempts++;
        throw new Error("non-retryable");
      });
    } catch {
      // Expected
    }

    expect(attempts).toBe(1);
  });

  test("should track retry count in stats", async () => {
    const { breaker } = createTestSetup({
      failureThreshold: 5,
      timeoutMs: 5000,
      retry: {
        retries: 2,
        minTimeoutMs: 10,
        maxTimeoutMs: 20,
      },
    });

    try {
      await breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    const stats = breaker.getStats();
    expect(stats.retryCount).toBe(2);
  });

  test("execute should not retry generic timeouts by default", async () => {
    let attempts = 0;
    const { breaker } = createTestSetup({
      timeoutMs: 20,
      retry: {
        retries: 3,
        minTimeoutMs: 1,
        maxTimeoutMs: 1,
      },
    });

    await expect(
      breaker.execute(async () => {
        attempts++;
        await new Promise((resolve) => setTimeout(resolve, 200));
        return "late";
      })
    ).rejects.toBeInstanceOf(BreakerTimeoutError);

    expect(attempts).toBe(1);
    expect(breaker.getStats().retryCount).toBe(0);
  });

  test("execute should retry generic timeouts when explicitly allowed", async () => {
    let attempts = 0;
    const { breaker } = createTestSetup({
      timeoutMs: 20,
      retry: {
        retries: 2,
        minTimeoutMs: 1,
        maxTimeoutMs: 1,
        shouldRetry: (err) => err instanceof BreakerTimeoutError,
      },
    });

    await expect(
      breaker.execute(async () => {
        attempts++;
        await new Promise((resolve) => setTimeout(resolve, 200));
        return "late";
      })
    ).rejects.toBeInstanceOf(BreakerTimeoutError);

    expect(attempts).toBe(3);
    expect(breaker.getStats().retryCount).toBe(2);
  });

  test("executeWithAbort should still retry abortable timeouts", async () => {
    let attempts = 0;
    const { breaker } = createTestSetup({
      timeoutMs: 20,
      retry: {
        retries: 2,
        minTimeoutMs: 1,
        maxTimeoutMs: 1,
      },
    });

    await expect(
      breaker.executeWithAbort(
        async (signal) =>
          new Promise<string>((_resolve, reject) => {
            attempts++;
            signal.addEventListener("abort", () => {
              reject(new DOMException("aborted", "AbortError"));
            });
          })
      )
    ).rejects.toBeInstanceOf(BreakerTimeoutError);

    expect(attempts).toBe(3);
    expect(breaker.getStats().retryCount).toBe(2);
  });
});
