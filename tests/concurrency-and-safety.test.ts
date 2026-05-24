import { describe, test, expect } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import { BreakerEventEmitter } from "../src/events/emitter";
import {
  CircuitState,
  CircuitOpenError,
  BreakerTimeoutError,
} from "../src/types";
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

  return { breaker, storeManager, emitter, sqliteStore, memoryStore };
}

describe("executeWithAbort concurrency safety", () => {
  test("concurrent executeWithAbort calls should not interfere with each other", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 200 });

    const results = await Promise.allSettled([
      breaker.executeWithAbort(async (_signal) => {
        await new Promise((r) => setTimeout(r, 50));
        return "first";
      }),
      breaker.executeWithAbort(async (_signal) => {
        await new Promise((r) => setTimeout(r, 50));
        return "second";
      }),
    ]);

    expect(results[0].status).toBe("fulfilled");
    expect(results[1].status).toBe("fulfilled");
    if (results[0].status === "fulfilled") expect(results[0].value).toBe("first");
    if (results[1].status === "fulfilled") expect(results[1].value).toBe("second");
  });

  test("concurrent execute and executeWithAbort should both have proper timeouts", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 80 });

    const results = await Promise.allSettled([
      breaker.execute(async () => {
        await new Promise((r) => setTimeout(r, 500));
        return "slow-execute";
      }),
      breaker.executeWithAbort(async (_signal) => {
        await new Promise((r) => setTimeout(r, 500));
        return "slow-abort";
      }),
    ]);

    expect(results[0].status).toBe("rejected");
    expect(results[1].status).toBe("rejected");
    if (results[0].status === "rejected") {
      expect(results[0].reason).toBeInstanceOf(BreakerTimeoutError);
    }
    if (results[1].status === "rejected") {
      expect(results[1].reason).toBeInstanceOf(BreakerTimeoutError);
    }
  });

  test("should throw BreakerTimeoutError even if fn resolves after timeout", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 50 });

    try {
      await breaker.executeWithAbort(async (_signal) => {
        await new Promise((r) => setTimeout(r, 200));
        return "late result";
      });
      expect.unreachable("should have thrown BreakerTimeoutError");
    } catch (err) {
      expect(err).toBeInstanceOf(BreakerTimeoutError);
    }
  });

  test("should throw at timeout even if fn ignores abort and never settles", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 25 });
    const start = Date.now();

    await expect(
      breaker.executeWithAbort(async (_signal) =>
        new Promise<string>(() => {
          // Never settles; timeout must still release the caller.
        })
      )
    ).rejects.toBeInstanceOf(BreakerTimeoutError);

    expect(Date.now() - start).toBeLessThan(250);
  });
});

describe("HALF_OPEN trial slot safety", () => {
  test("trial slot should be released when error is not counted", async () => {
    const { breaker, storeManager } = createTestSetup({
      failureThreshold: 1,
      errorClassifier: () => ({
        shouldCount: false,
        shouldRetry: false,
      }),
    });

    await storeManager.setState("test-service", CircuitState.HALF_OPEN);

    try {
      await breaker.execute(async () => {
        throw new Error("ignored error");
      });
    } catch {
      // Expected
    }

    expect(await breaker.getState()).toBe(CircuitState.HALF_OPEN);

    // A second request must be able to take the trial slot
    const result = await breaker.execute(async () => "trial success");
    expect(result).toBe("trial success");
    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });

  test("trial slot should be released when shouldTrip is false", async () => {
    const { breaker, storeManager } = createTestSetup({
      failureThreshold: 1,
      errorClassifier: () => ({
        shouldCount: true,
        shouldRetry: false,
        shouldTrip: false,
      }),
    });

    await storeManager.setState("test-service", CircuitState.HALF_OPEN);

    try {
      await breaker.execute(async () => {
        throw new Error("counted but not tripping");
      });
    } catch {
      // Expected
    }

    expect(await breaker.getState()).toBe(CircuitState.HALF_OPEN);

    const result = await breaker.execute(async () => "recovered");
    expect(result).toBe("recovered");
    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });
});

describe("Config validation", () => {
  test("should throw if both failureThreshold and percentageThreshold are set", () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    expect(() => {
      new CircuitBreaker(
        "dual-config",
        {
          failureThreshold: 5,
          percentageThreshold: 50,
          volumeThreshold: 10,
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
        },
        storeManager,
        emitter
      );
    }).toThrow("set either failureThreshold or percentageThreshold, not both");
  });

  test("should throw if timeoutMs is 0 or negative", () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    expect(() => {
      new CircuitBreaker(
        "bad-timeout",
        {
          failureThreshold: 3,
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 0,
        },
        storeManager,
        emitter
      );
    }).toThrow("timeoutMs must be > 0");
  });

  test("should throw if windowSecs is 0 or negative", () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    expect(() => {
      new CircuitBreaker(
        "bad-window",
        {
          failureThreshold: 3,
          windowSecs: 0,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
        },
        storeManager,
        emitter
      );
    }).toThrow("windowSecs must be > 0");
  });

  test("should throw if resetTimeoutSecs is 0 or negative", () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    expect(() => {
      new CircuitBreaker(
        "bad-reset",
        {
          failureThreshold: 3,
          windowSecs: 60,
          resetTimeoutSecs: -1,
          timeoutMs: 5000,
        },
        storeManager,
        emitter
      );
    }).toThrow("resetTimeoutSecs must be > 0");
  });
});

describe("Store consistency", () => {
  test("incrementFailure should write to both Memory and SQLite", async () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);

    await storeManager.incrementFailure("test-svc", 60);
    await storeManager.incrementFailure("test-svc", 60);

    const memCounts = await memoryStore.getWindowCounts("test-svc", 60);
    const sqlCounts = await sqliteStore.getWindowCounts("test-svc", 60);

    expect(memCounts.failures).toBe(2);
    expect(sqlCounts.failures).toBe(2);
  });

  test("incrementSuccess should write to both Memory and SQLite", async () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);

    await storeManager.incrementSuccess("test-svc", 60);
    await storeManager.incrementSuccess("test-svc", 60);
    await storeManager.incrementSuccess("test-svc", 60);

    const memCounts = await memoryStore.getWindowCounts("test-svc", 60);
    const sqlCounts = await sqliteStore.getWindowCounts("test-svc", 60);

    expect(memCounts.successes).toBe(3);
    expect(sqlCounts.successes).toBe(3);
  });

  test("getState from SQLite should cache result in MemoryStore", async () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);

    await sqliteStore.setState("cached-svc", CircuitState.OPEN, 60);

    const state1 = await storeManager.getState("cached-svc");
    expect(state1).toBe(CircuitState.OPEN);

    expect(memoryStore.hasFreshEntry("cached-svc")).toBe(true);
    const state2 = await storeManager.getState("cached-svc");
    expect(state2).toBe(CircuitState.OPEN);
  });

  test("should track successes in absolute mode for diagnostics", async () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);

    const breaker = new CircuitBreaker(
      "abs-svc",
      {
        failureThreshold: 5,
        windowSecs: 60,
        resetTimeoutSecs: 10,
        timeoutMs: 5000,
      },
      storeManager,
      new BreakerEventEmitter()
    );

    await breaker.execute(async () => "ok");
    await breaker.execute(async () => "ok");
    await breaker.execute(async () => "ok");

    const stats = breaker.getStats();
    expect(stats.successCount).toBe(3);

    const counts = await storeManager.getWindowCounts("abs-svc", 60);
    expect(counts.successes).toBe(3);
  });
});

describe("State transition CAS", () => {
  test("concurrent first failures should emit opened only once", async () => {
    const { breaker, emitter } = createTestSetup({
      failureThreshold: 1,
      timeoutMs: 1000,
    });
    let openedCount = 0;

    emitter.on("opened", () => {
      openedCount++;
    });

    const fail = async () => {
      const err = new Error("upstream failed");
      (err as { status?: number }).status = 500;
      throw err;
    };

    await Promise.allSettled(
      Array.from({ length: 5 }, () => breaker.execute(fail))
    );

    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(await breaker.getState()).toBe(CircuitState.OPEN);
    expect(openedCount).toBe(1);
  });
});
