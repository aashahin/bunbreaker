import { afterEach, describe, test, expect } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import { BreakerEventEmitter } from "../src/events/emitter";
import { CircuitState } from "../src/types";
import type { BreakerConfig } from "../src/types";

const originalNow = Date.now;

afterEach(() => {
  Date.now = originalNow;
});

function createTestSetup(configOverrides?: Partial<BreakerConfig>) {
  const memoryStore = new MemoryStore(7000);
  const sqliteStore = new SQLiteStore(":memory:");
  const storeManager = new StoreManager(null, sqliteStore, memoryStore);
  const emitter = new BreakerEventEmitter();

  const config: BreakerConfig = {
    percentageThreshold: 50,
    volumeThreshold: 4,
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

describe("Percentage-based thresholding", () => {
  test("should NOT trip when below volume threshold", async () => {
    // volumeThreshold = 4, so 2 requests are too few to evaluate
    const { breaker } = createTestSetup({
      percentageThreshold: 50,
      volumeThreshold: 4,
    });

    // 2 failures out of 2 requests (100% error rate, but only 2 requests)
    for (let i = 0; i < 2; i++) {
      try {
        await breaker.execute(async () => {
          const err = new Error("fail");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.CLOSED);
  });

  test("should NOT trip when below percentage threshold", async () => {
    // 50% threshold, 4 volume — 1 failure out of 5 = 20%, below threshold
    const { breaker } = createTestSetup({
      percentageThreshold: 50,
      volumeThreshold: 4,
    });

    // 4 successes
    for (let i = 0; i < 4; i++) {
      await breaker.execute(async () => "ok");
    }

    // 1 failure (20% error rate)
    try {
      await breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.CLOSED);
  });

  test("should trip when above both volume and percentage thresholds", async () => {
    const { breaker } = createTestSetup({
      percentageThreshold: 50,
      volumeThreshold: 4,
    });

    // 2 successes
    await breaker.execute(async () => "ok");
    await breaker.execute(async () => "ok");

    // 3 failures → 3/(3+2) = 60% error rate, above 50% threshold, total 5 > volume 4
    for (let i = 0; i < 3; i++) {
      try {
        await breaker.execute(async () => {
          const err = new Error("fail");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.OPEN);
  });

  test("should emit opened event when percentage threshold triggers", async () => {
    const { breaker, emitter } = createTestSetup({
      percentageThreshold: 50,
      volumeThreshold: 2,
    });

    let openedEvent = false;
    emitter.on("opened", () => {
      openedEvent = true;
    });

    // 1 success + 2 failures → 66% error rate, total 3 > volume 2
    await breaker.execute(async () => "ok");

    for (let i = 0; i < 2; i++) {
      try {
        await breaker.execute(async () => {
          const err = new Error("fail");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }
    }

    expect(openedEvent).toBe(true);
  });

  test("should reset counts on circuit close", async () => {
    const { breaker, storeManager } = createTestSetup({
      percentageThreshold: 50,
      volumeThreshold: 2,
    });

    // Trip the circuit
    for (let i = 0; i < 3; i++) {
      try {
        await breaker.execute(async () => {
          const err = new Error("fail");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }
    }

    expect(await breaker.getState()).toBe(CircuitState.OPEN);

    // Force HALF_OPEN and succeed → CLOSED with reset counters
    await storeManager.setState("test-service", CircuitState.HALF_OPEN);
    await breaker.execute(async () => "recovered");

    expect(await breaker.getState()).toBe(CircuitState.CLOSED);

    // After reset, 1 failure should not trip (below volume threshold of 2)
    try {
      await breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });

  test("should use one shared fallback request window for successes and failures", async () => {
    const start = 1_000_000_000;
    Date.now = () => start;
    const { breaker } = createTestSetup({
      percentageThreshold: 75,
      volumeThreshold: 2,
      windowSecs: 60,
    });

    await breaker.execute(async () => "ok");
    await breaker.execute(async () => "ok");

    Date.now = () => start + 59_000;
    await expect(
      breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      })
    ).rejects.toThrow("fail");
    expect(await breaker.getState()).toBe(CircuitState.CLOSED);

    Date.now = () => start + 61_000;
    await expect(
      breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      })
    ).rejects.toThrow("fail");

    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });

  test("should throw if neither threshold is provided", () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    expect(() => {
      new CircuitBreaker(
        "bad-config",
        {
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
        } as any,
        storeManager,
        emitter
      );
    }).toThrow("must set either failureThreshold or percentageThreshold");
  });

  test("should throw if percentageThreshold without volumeThreshold", () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    expect(() => {
      new CircuitBreaker(
        "bad-config",
        {
          percentageThreshold: 50,
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
        },
        storeManager,
        emitter
      );
    }).toThrow("percentageThreshold requires volumeThreshold");
  });

  test("should still work with absolute failureThreshold (backward compat)", async () => {
    const memoryStore = new MemoryStore(7000);
    const sqliteStore = new SQLiteStore(":memory:");
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();

    const breaker = new CircuitBreaker(
      "absolute-test",
      {
        failureThreshold: 3,
        windowSecs: 60,
        resetTimeoutSecs: 10,
        timeoutMs: 5000,
      },
      storeManager,
      emitter
    );

    for (let i = 0; i < 3; i++) {
      try {
        await breaker.execute(async () => {
          const err = new Error("fail");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.OPEN);
  });
});
