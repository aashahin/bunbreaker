import { describe, test, expect } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import { BreakerEventEmitter } from "../src/events/emitter";
import { CircuitState } from "../src/types";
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

describe("shouldTrip classification", () => {
  test("should count error but NOT trip circuit when shouldTrip is false", async () => {
    const { breaker } = createTestSetup({
      failureThreshold: 2,
      errorClassifier: () => ({
        shouldCount: true,
        shouldRetry: false,
        shouldTrip: false,
      }),
    });

    for (let i = 0; i < 10; i++) {
      try {
        await breaker.execute(async () => {
          throw new Error("counted but not tripping");
        });
      } catch {
        // Expected
      }
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.CLOSED);
  });

  test("should trip when shouldTrip is true (explicit)", async () => {
    const { breaker } = createTestSetup({
      failureThreshold: 2,
      errorClassifier: () => ({
        shouldCount: true,
        shouldRetry: false,
        shouldTrip: true,
      }),
    });

    for (let i = 0; i < 2; i++) {
      try {
        await breaker.execute(async () => {
          throw new Error("trip error");
        });
      } catch {
        // Expected
      }
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.OPEN);
  });

  test("should default shouldTrip to shouldCount when omitted", async () => {
    const { breaker } = createTestSetup({
      failureThreshold: 2,
      errorClassifier: () => ({
        shouldCount: true,
        shouldRetry: false,
      }),
    });

    for (let i = 0; i < 2; i++) {
      try {
        await breaker.execute(async () => {
          throw new Error("default trip");
        });
      } catch {
        // Expected
      }
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.OPEN);
  });

  test("should not transition HALF_OPEN to OPEN when shouldTrip is false", async () => {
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
        throw new Error("trial failure but don't trip");
      });
    } catch {
      // Expected
    }

    const state = await breaker.getState();
    expect(state).toBe(CircuitState.HALF_OPEN);
  });
});
