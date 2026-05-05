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

describe("Diagnostics stats", () => {
  test("should track useCount and lastUsedAt", async () => {
    const { breaker } = createTestSetup();

    await breaker.execute(async () => "ok");
    await breaker.execute(async () => "ok");

    const stats = breaker.getStats();
    expect(stats.useCount).toBe(2);
    expect(stats.lastUsedAt).toBeDefined();
  });

  test("should track successCount", async () => {
    const { breaker } = createTestSetup();

    await breaker.execute(async () => "ok");

    const stats = breaker.getStats();
    expect(stats.successCount).toBe(1);
  });

  test("should track failureCount", async () => {
    const { breaker } = createTestSetup();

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
    expect(stats.failureCount).toBe(1);
  });

  test("should track rejectCount when OPEN", async () => {
    const { breaker } = createTestSetup({ failureThreshold: 1 });

    // Trigger OPEN
    try {
      await breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    // This should be rejected
    try {
      await breaker.execute(async () => "never");
    } catch {
      // Expected
    }

    const stats = breaker.getStats();
    expect(stats.rejectCount).toBe(1);
  });

  test("should track timeoutCount", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 50 });

    try {
      await breaker.execute(
        () => new Promise((resolve) => setTimeout(resolve, 500))
      );
    } catch {
      // Expected
    }

    const stats = breaker.getStats();
    expect(stats.timeoutCount).toBe(1);
  });

  test("should track lastOpenedAt and lastClosedAt", async () => {
    const { breaker, storeManager } = createTestSetup({ failureThreshold: 1 });

    // Trigger OPEN
    try {
      await breaker.execute(async () => {
        const err = new Error("fail");
        (err as any).status = 500;
        throw err;
      });
    } catch {
      // Expected
    }

    let stats = breaker.getStats();
    expect(stats.lastOpenedAt).toBeDefined();

    // Force HALF_OPEN and succeed to trigger close
    await storeManager.setState("test-service", CircuitState.HALF_OPEN);
    await breaker.execute(async () => "recovered");

    stats = breaker.getStats();
    expect(stats.lastClosedAt).toBeDefined();
  });

  test("should return a copy of stats (not a reference)", async () => {
    const { breaker } = createTestSetup();
    const stats1 = breaker.getStats();
    await breaker.execute(async () => "ok");
    const stats2 = breaker.getStats();

    expect(stats1.useCount).toBe(0);
    expect(stats2.useCount).toBe(1);
  });

  test("should track createdAt timestamp", () => {
    const before = Date.now();
    const { breaker } = createTestSetup();
    const after = Date.now();

    const stats = breaker.getStats();
    expect(stats.createdAt).toBeGreaterThanOrEqual(before);
    expect(stats.createdAt).toBeLessThanOrEqual(after);
  });
});
