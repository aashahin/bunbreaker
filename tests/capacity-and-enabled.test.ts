import { describe, it, expect } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { StoreManager } from "../src/stores/store-manager";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { MemoryStore } from "../src/stores/memory.store";
import { BreakerEventEmitter } from "../src/events/emitter";
import { LocalEventQueue } from "../src/fallback/queue";
import {
  BreakerTimeoutError,
  CapacityExceededError,
  CircuitOpenError,
  CircuitState,
} from "../src/types";

function createTestBreaker(overrides: Record<string, unknown> = {}) {
  const sqliteStore = new SQLiteStore(":memory:");
  const memoryStore = new MemoryStore(7000);
  const storeManager = new StoreManager(null, sqliteStore, memoryStore);
  const emitter = new BreakerEventEmitter();

  const config = {
    failureThreshold: 5,
    windowSecs: 60,
    resetTimeoutSecs: 30,
    timeoutMs: 1000,
    ...overrides,
  };

  const breaker = new CircuitBreaker("test", config, storeManager, emitter);
  return { breaker, storeManager, emitter, sqliteStore };
}

// ─── B1: Capacity Semaphore ──────────────────────────────────────────────────

describe("Capacity semaphore", () => {
  it("should reject when at capacity even if circuit is CLOSED", async () => {
    const { breaker } = createTestBreaker({ capacity: 2, timeoutMs: 500 });

    // Start 2 slow operations that fill capacity
    const slow1 = breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("a"), 200))
    );
    const slow2 = breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("b"), 200))
    );

    // Third should be rejected immediately
    try {
      await breaker.execute(() => Promise.resolve("c"));
      throw new Error("should have thrown");
    } catch (err) {
      expect(err).toBeInstanceOf(CapacityExceededError);
    }

    // Wait for the slow ones to complete
    const [r1, r2] = await Promise.all([slow1, slow2]);
    expect(r1).toBe("a");
    expect(r2).toBe("b");
  });

  it("should allow requests after capacity frees up", async () => {
    const { breaker } = createTestBreaker({ capacity: 1, timeoutMs: 500 });

    // Fill capacity
    const result1 = await breaker.execute(() => Promise.resolve("first"));
    expect(result1).toBe("first");

    // Should still work — capacity freed after first completed
    const result2 = await breaker.execute(() => Promise.resolve("second"));
    expect(result2).toBe("second");
  });

  it("should free capacity even when function throws", async () => {
    const { breaker } = createTestBreaker({ capacity: 1, timeoutMs: 500 });

    // Fill capacity with a failing operation
    try {
      await breaker.execute(() => Promise.reject(new Error("fail")));
    } catch {
      // expected
    }

    // Capacity should be freed — next request should work
    const result = await breaker.execute(() => Promise.resolve("ok"));
    expect(result).toBe("ok");
  });

  it("should use fallback when at capacity and fallback is configured", async () => {
    let fallbackError: unknown;
    const { breaker } = createTestBreaker({
      capacity: 1,
      timeoutMs: 500,
      fallback: async (err: unknown) => {
        fallbackError = err;
        return "fallback-result";
      },
    });

    // Fill capacity
    const slow = breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("slow"), 200))
    );

    // At capacity — should use fallback
    const result = await breaker.execute(() => Promise.resolve("fast"));
    expect(result).toBe("fallback-result");
    expect(fallbackError).toBeInstanceOf(CapacityExceededError);

    // Wait for slow to finish
    await slow;
  });

  it("should track rejectCount for capacity rejections", async () => {
    const { breaker } = createTestBreaker({ capacity: 1, timeoutMs: 500 });

    const slow = breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("ok"), 200))
    );

    try {
      await breaker.execute(() => Promise.resolve("rejected"));
    } catch {
      // expected
    }

    await slow;
    const stats = breaker.getStats();
    expect(stats.rejectCount).toBe(1);
  });

  it("should not enqueue payloads for capacity rejections", async () => {
    const sqliteStore = new SQLiteStore(":memory:");
    const memoryStore = new MemoryStore(7000);
    const storeManager = new StoreManager(null, sqliteStore, memoryStore);
    const queue = new LocalEventQueue(sqliteStore);
    const breaker = new CircuitBreaker(
      "test",
      {
        failureThreshold: 5,
        windowSecs: 60,
        resetTimeoutSecs: 30,
        timeoutMs: 1000,
        capacity: 1,
        fallback: async () => "fallback",
      },
      storeManager,
      new BreakerEventEmitter(),
      queue
    );

    const slow = breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("ok"), 200))
    );

    const result = await breaker.execute(
      () => Promise.resolve("rejected"),
      { id: "capacity-overflow" }
    );

    expect(result).toBe("fallback");
    expect(queue.pendingCount("test")).toBe(0);

    await slow;
  });

  it("should emit capacity_rejected when at capacity", async () => {
    const { breaker, emitter } = createTestBreaker({ capacity: 1, timeoutMs: 500 });
    const events: string[] = [];
    emitter.on("*", (event) => {
      events.push(event.type);
    });

    const slow = breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("ok"), 200))
    );

    await expect(
      breaker.execute(() => Promise.resolve("rejected"))
    ).rejects.toBeInstanceOf(CapacityExceededError);

    await slow;
    expect(events).toContain("capacity_rejected");
  });

  it("should release capacity when execute() times out even if work never settles", async () => {
    const { breaker } = createTestBreaker({ capacity: 1, timeoutMs: 25 });

    const slow = breaker.execute(
      () =>
        new Promise(() => {
          // Never settles; capacity must still be released at breaker timeout.
        })
    );

    await expect(slow).rejects.toBeInstanceOf(BreakerTimeoutError);

    await expect(
      breaker.execute(() => Promise.resolve("after-release"))
    ).resolves.toBe("after-release");
  });

  it("should throw if capacity is 0 or negative", () => {
    expect(() => createTestBreaker({ capacity: 0 })).toThrow(
      "capacity must be > 0"
    );
    expect(() => createTestBreaker({ capacity: -5 })).toThrow(
      "capacity must be > 0"
    );
  });

  it("should not limit concurrency when capacity is not set", async () => {
    const { breaker } = createTestBreaker({ timeoutMs: 500 });

    // Start many concurrent operations — all should proceed
    const results = await Promise.all(
      Array.from({ length: 50 }, (_, i) =>
        breaker.execute(() => Promise.resolve(i))
      )
    );

    expect(results.length).toBe(50);
  });
});

// ─── B2: Enabled Kill-Switch ─────────────────────────────────────────────────

describe("Enabled kill-switch", () => {
  it("should pass through directly when enabled is false", async () => {
    const { breaker } = createTestBreaker({ enabled: false });

    const result = await breaker.execute(() => Promise.resolve("direct"));
    expect(result).toBe("direct");
  });

  it("should not check circuit state when disabled", async () => {
    const { breaker, storeManager } = createTestBreaker({ enabled: false });

    // Force the circuit to OPEN
    await storeManager.setState("test", CircuitState.OPEN, 60);

    // Should still execute — disabled means no circuit logic
    const result = await breaker.execute(() => Promise.resolve("bypassed"));
    expect(result).toBe("bypassed");
  });

  it("should not count failures toward threshold when disabled", async () => {
    const { breaker } = createTestBreaker({
      enabled: false,
      failureThreshold: 1,
    });

    // Fail multiple times
    for (let i = 0; i < 5; i++) {
      try {
        await breaker.execute(() => Promise.reject(new Error("fail")));
      } catch {
        // expected
      }
    }

    // Should still execute normally (no trip to OPEN)
    const result = await breaker.execute(() => Promise.resolve("still-works"));
    expect(result).toBe("still-works");
  });

  it("should still track stats when disabled", async () => {
    const { breaker } = createTestBreaker({ enabled: false });

    await breaker.execute(() => Promise.resolve("ok"));
    try {
      await breaker.execute(() => Promise.reject(new Error("fail")));
    } catch {
      // expected
    }

    const stats = breaker.getStats();
    expect(stats.useCount).toBe(2);
    expect(stats.successCount).toBe(1);
    expect(stats.failureCount).toBe(1);
  });

  it("should default to enabled when not specified", async () => {
    const { breaker, storeManager } = createTestBreaker({});

    // Force OPEN
    await storeManager.setState("test", CircuitState.OPEN, 60);

    // Should respect OPEN state — breaker is enabled by default
    try {
      await breaker.execute(() => Promise.resolve("should-not-reach"));
      throw new Error("should have thrown");
    } catch (err) {
      expect(err).toBeInstanceOf(CircuitOpenError);
    }
  });

  it("should be active when enabled is explicitly true", async () => {
    const { breaker, storeManager } = createTestBreaker({ enabled: true });

    // Force OPEN
    await storeManager.setState("test", CircuitState.OPEN, 60);

    // Should respect OPEN state
    try {
      await breaker.execute(() => Promise.resolve("should-not-reach"));
      throw new Error("should have thrown");
    } catch (err) {
      expect(err).toBeInstanceOf(CircuitOpenError);
    }
  });

  it("should toggle enabled state at runtime", async () => {
    const { breaker, storeManager } = createTestBreaker({ enabled: true });

    await storeManager.setState("test", CircuitState.OPEN, 60);

    await expect(
      breaker.execute(() => Promise.resolve("blocked"))
    ).rejects.toBeInstanceOf(CircuitOpenError);

    breaker.setEnabled(false);
    await expect(
      breaker.execute(() => Promise.resolve("bypassed"))
    ).resolves.toBe("bypassed");

    breaker.setEnabled(true);
    await expect(
      breaker.execute(() => Promise.resolve("blocked-again"))
    ).rejects.toBeInstanceOf(CircuitOpenError);
    expect(breaker.config.enabled).toBe(true);
  });

  it("should expose an immutable validated config snapshot", () => {
    const original = {
      failureThreshold: 5,
      windowSecs: 60,
      resetTimeoutSecs: 30,
      timeoutMs: 1000,
      retry: { retries: 1 },
    };
    const { breaker } = createTestBreaker(original);

    original.timeoutMs = 1;
    original.retry.retries = 99;

    expect(breaker.config.timeoutMs).toBe(1000);
    expect(breaker.config.retry?.retries).toBe(1);
    expect(() => {
      (breaker.config as { timeoutMs: number }).timeoutMs = 1;
    }).toThrow();
  });

  it("should NOT apply timeout when disabled via execute()", async () => {
    // Breaker has 100ms timeout but is disabled — timeout must not fire
    const { breaker } = createTestBreaker({ enabled: false, timeoutMs: 100 });

    const result = await breaker.execute(
      () => new Promise((resolve) => setTimeout(() => resolve("slow"), 250))
    );
    // If raceWithTimeout was applied, this would throw BreakerTimeoutError
    expect(result).toBe("slow");
  });

  it("should NOT apply timeout when disabled via executeWithAbort()", async () => {
    const { breaker } = createTestBreaker({ enabled: false, timeoutMs: 100 });

    const result = await breaker.executeWithAbort(
      (_signal) => new Promise((resolve) => setTimeout(() => resolve("slow"), 250))
    );
    expect(result).toBe("slow");
  });
});

// ─── B3: executeSelfTimed ────────────────────────────────────────────────────

describe("executeSelfTimed", () => {
  it("should execute with circuit breaker state management", async () => {
    const { breaker } = createTestBreaker({});

    const result = await breaker.executeSelfTimed(() =>
      Promise.resolve("managed")
    );
    expect(result).toBe("managed");
  });

  it("should NOT apply timeout race", async () => {
    // Breaker has 100ms timeout, but executeSelfTimed should NOT enforce it
    const { breaker } = createTestBreaker({ timeoutMs: 100 });

    const result = await breaker.executeSelfTimed(
      () => new Promise((resolve) => setTimeout(() => resolve("slow"), 200))
    );
    // If raceWithTimeout was applied, this would throw BreakerTimeoutError
    expect(result).toBe("slow");
  });

  it("should still check OPEN state and reject", async () => {
    const { breaker, storeManager } = createTestBreaker({});

    // Force OPEN
    await storeManager.setState("test", CircuitState.OPEN, 60);

    try {
      await breaker.executeSelfTimed(() => Promise.resolve("should-not"));
      throw new Error("should have thrown");
    } catch (err) {
      expect(err).toBeInstanceOf(CircuitOpenError);
    }
  });

  it("should count failures and trip the circuit", async () => {
    const { breaker } = createTestBreaker({
      failureThreshold: 2,
      timeoutMs: 5000,
    });

    // Fail twice to trip
    for (let i = 0; i < 2; i++) {
      try {
        await breaker.executeSelfTimed(() =>
          Promise.reject(new Error("server-error"))
        );
      } catch {
        // expected
      }
    }

    // Should be OPEN now
    const state = await breaker.getState();
    expect(state).toBe(CircuitState.OPEN);
  });

  it("should respect capacity when set", async () => {
    const { breaker } = createTestBreaker({ capacity: 1, timeoutMs: 5000 });

    // Fill capacity
    const slow = breaker.executeSelfTimed(
      () => new Promise((resolve) => setTimeout(() => resolve("ok"), 200))
    );

    // Should be rejected at capacity
    try {
      await breaker.executeSelfTimed(() => Promise.resolve("rejected"));
      throw new Error("should have thrown");
    } catch (err) {
      expect(err).toBeInstanceOf(CapacityExceededError);
    }

    await slow;
  });
});

// ─── Config Validation: percentageThreshold range ────────────────────────────

describe("percentageThreshold validation", () => {
  it("should throw if percentageThreshold is negative", () => {
    expect(() =>
      createTestBreaker({
        failureThreshold: undefined,
        percentageThreshold: -1,
        volumeThreshold: 10,
      })
    ).toThrow("percentageThreshold must be 0–100");
  });

  it("should throw if percentageThreshold is over 100", () => {
    expect(() =>
      createTestBreaker({
        failureThreshold: undefined,
        percentageThreshold: 150,
        volumeThreshold: 10,
      })
    ).toThrow("percentageThreshold must be 0–100");
  });

  it("should accept percentageThreshold at boundaries", () => {
    // 0 and 100 should be valid
    expect(() =>
      createTestBreaker({
        failureThreshold: undefined,
        percentageThreshold: 0,
        volumeThreshold: 10,
      })
    ).not.toThrow();

    expect(() =>
      createTestBreaker({
        failureThreshold: undefined,
        percentageThreshold: 100,
        volumeThreshold: 10,
      })
    ).not.toThrow();
  });
});

describe("numeric config validation", () => {
  it("should throw for invalid failureThreshold", () => {
    expect(() => createTestBreaker({ failureThreshold: 0 })).toThrow(
      "failureThreshold must be > 0"
    );
    expect(() => createTestBreaker({ failureThreshold: Number.NaN })).toThrow(
      "failureThreshold must be > 0"
    );
    expect(() => createTestBreaker({ failureThreshold: 1.5 })).toThrow(
      "failureThreshold must be > 0 and an integer"
    );
  });

  it("should throw for invalid volumeThreshold", () => {
    expect(() =>
      createTestBreaker({
        failureThreshold: undefined,
        percentageThreshold: 50,
        volumeThreshold: 0,
      })
    ).toThrow("volumeThreshold must be > 0");
    expect(() =>
      createTestBreaker({
        failureThreshold: undefined,
        percentageThreshold: 50,
        volumeThreshold: 2.5,
      })
    ).toThrow("volumeThreshold must be > 0 and an integer");
  });

  it("should throw for fractional timing and capacity config", () => {
    expect(() => createTestBreaker({ timeoutMs: 1.5 })).toThrow(
      "timeoutMs must be > 0 and an integer"
    );
    expect(() => createTestBreaker({ windowSecs: 1.5 })).toThrow(
      "windowSecs must be > 0 and an integer"
    );
    expect(() => createTestBreaker({ resetTimeoutSecs: 1.5 })).toThrow(
      "resetTimeoutSecs must be > 0 and an integer"
    );
    expect(() => createTestBreaker({ capacity: 1.5 })).toThrow(
      "capacity must be > 0 and an integer"
    );
  });

  it("should throw for invalid retry config", () => {
    expect(() => createTestBreaker({ retry: { retries: -1 } })).toThrow(
      "retry.retries must be an integer >= 0"
    );
    expect(() =>
      createTestBreaker({
        retry: {
          retries: 1,
          minTimeoutMs: 10,
          maxTimeoutMs: 5,
        },
      })
    ).toThrow("retry.maxTimeoutMs must be >= retry.minTimeoutMs");
  });

  it("should throw for invalid queue safety config", () => {
    expect(() => createTestBreaker({ queueMaxPending: -1 })).toThrow(
      "queueMaxPending must be an integer >= 0"
    );
    expect(() => createTestBreaker({ queueMaxPayloadBytes: 1.5 })).toThrow(
      "queueMaxPayloadBytes must be an integer >= 0"
    );
    expect(() => createTestBreaker({ queuePendingTtlSecs: -1 })).toThrow(
      "queuePendingTtlSecs must be an integer >= 0"
    );
  });
});
