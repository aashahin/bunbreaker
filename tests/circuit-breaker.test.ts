import { describe, test, expect, beforeEach } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import type { RedisStore } from "../src/stores/redis.store";
import { BreakerEventEmitter } from "../src/events/emitter";
import { LocalEventQueue } from "../src/fallback/queue";
import { CircuitState, CircuitOpenError, BreakerTimeoutError } from "../src/types";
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

  const breaker = new CircuitBreaker("test-service", config, storeManager, emitter);

  return { breaker, storeManager, emitter, sqliteStore, memoryStore };
}

describe("CircuitBreaker", () => {
  describe("CLOSED state", () => {
    test("should execute function successfully when CLOSED", async () => {
      const { breaker } = createTestSetup();

      const result = await breaker.execute(async () => "success");
      expect(result).toBe("success");
    });

    test("should count failures toward threshold", async () => {
      const { breaker } = createTestSetup({ failureThreshold: 3 });

      // Two failures — should still be CLOSED
      for (let i = 0; i < 2; i++) {
        try {
          await breaker.execute(async () => {
            const err = new Error("server error");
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

    test("should transition to OPEN when threshold exceeded", async () => {
      const { breaker, emitter } = createTestSetup({ failureThreshold: 3 });

      let openedEvent = false;
      emitter.on("opened", () => {
        openedEvent = true;
      });

      // Trigger 3 failures to exceed threshold
      for (let i = 0; i < 3; i++) {
        try {
          await breaker.execute(async () => {
            const err = new Error("server error");
            (err as any).status = 500;
            throw err;
          });
        } catch {
          // Expected
        }
      }

      const state = await breaker.getState();
      expect(state).toBe(CircuitState.OPEN);
      expect(openedEvent).toBe(true);
    });

    test("should not count 4xx errors toward threshold", async () => {
      const { breaker } = createTestSetup({ failureThreshold: 2 });

      // 4xx error should not count
      for (let i = 0; i < 5; i++) {
        try {
          await breaker.execute(async () => {
            const err = new Error("not found");
            (err as any).status = 404;
            throw err;
          });
        } catch {
          // Expected
        }
      }

      const state = await breaker.getState();
      expect(state).toBe(CircuitState.CLOSED);
    });

    test("should count 429 errors toward threshold", async () => {
      const { breaker } = createTestSetup({ failureThreshold: 2 });

      for (let i = 0; i < 2; i++) {
        try {
          await breaker.execute(async () => {
            const err = new Error("rate limited");
            (err as any).status = 429;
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

  describe("OPEN state", () => {
    test("should reject requests when OPEN (no fallback)", async () => {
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

      // Should throw CircuitOpenError
      expect(
        breaker.execute(async () => "should not reach")
      ).rejects.toBeInstanceOf(CircuitOpenError);
    });

    test("should execute fallback when OPEN", async () => {
      const { breaker } = createTestSetup({
        failureThreshold: 1,
        fallback: async () => ({ status: "queued" }),
      });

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

      const result = await breaker.execute(async () => ({
        status: "should not reach",
      }));
      expect(result).toEqual({ status: "queued" });
    });

    test("should emit rejected event when OPEN without fallback", async () => {
      const { breaker, emitter } = createTestSetup({ failureThreshold: 1 });

      let rejectedEvent = false;
      emitter.on("rejected", () => {
        rejectedEvent = true;
      });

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

      try {
        await breaker.execute(async () => "never");
      } catch {
        // Expected
      }

      expect(rejectedEvent).toBe(true);
    });

    test("should emit fallback event when OPEN with fallback", async () => {
      const { breaker, emitter } = createTestSetup({
        failureThreshold: 1,
        fallback: async () => "fallback",
      });

      let fallbackEvent = false;
      emitter.on("fallback", () => {
        fallbackEvent = true;
      });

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

      await breaker.execute(async () => "never");

      expect(fallbackEvent).toBe(true);
    });

    test("should enqueue payload when OPEN and fallback is used", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const storeManager = new StoreManager(null, sqliteStore, memoryStore);
      const emitter = new BreakerEventEmitter();
      const queue = new LocalEventQueue(sqliteStore);
      const breaker = new CircuitBreaker(
        "payment-api",
        {
          failureThreshold: 1,
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
          fallback: async () => ({ status: "queued" }),
        },
        storeManager,
        emitter,
        queue
      );

      try {
        await breaker.execute(async () => {
          const err = new Error("fail");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }

      const payload = { orderId: "ord_123" };
      const result = await breaker.execute(
        async () => ({ status: "should not reach" }),
        payload
      );

      expect(result).toEqual({ status: "queued" });
      const [event] = queue.fetchPending("payment-api", 10);
      expect(JSON.parse(event!.payload)).toEqual(payload);
    });

    test("should still execute fallback if queue serialization fails", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const storeManager = new StoreManager(null, sqliteStore, memoryStore);
      const emitter = new BreakerEventEmitter();
      const queue = new LocalEventQueue(sqliteStore);
      const breaker = new CircuitBreaker(
        "payment-api",
        {
          failureThreshold: 1,
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
          fallback: async () => ({ status: "queued" }),
        },
        storeManager,
        emitter,
        queue
      );
      let queueError = false;
      emitter.on("queue_error", () => {
        queueError = true;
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

      const circular: Record<string, unknown> = {};
      circular.self = circular;

      const result = await breaker.execute(
        async () => ({ status: "should not reach" }),
        circular
      );

      expect(result).toEqual({ status: "queued" });
      expect(queueError).toBe(true);
    });
  });

  describe("HALF_OPEN state", () => {
    test("should transition to CLOSED on successful trial", async () => {
      const { breaker, storeManager } = createTestSetup({ failureThreshold: 1 });

      // Force to HALF_OPEN
      await storeManager.setState("test-service", CircuitState.HALF_OPEN);

      // Successful trial → should close
      await breaker.execute(async () => "success");

      const state = await breaker.getState();
      expect(state).toBe(CircuitState.CLOSED);
    });

    test("should transition back to OPEN on failed trial", async () => {
      const { breaker, storeManager } = createTestSetup({ failureThreshold: 1 });

      // Force to HALF_OPEN
      await storeManager.setState("test-service", CircuitState.HALF_OPEN);

      try {
        await breaker.execute(async () => {
          const err = new Error("still failing");
          (err as any).status = 500;
          throw err;
        });
      } catch {
        // Expected
      }

      const state = await breaker.getState();
      expect(state).toBe(CircuitState.OPEN);
    });
  });

  describe("Timeout", () => {
    test("should timeout long-running operations", async () => {
      const { breaker } = createTestSetup({ timeoutMs: 100 });

      const start = Date.now();
      try {
        await breaker.execute(
          () => new Promise((resolve) => setTimeout(resolve, 5000))
        );
      } catch (err) {
        expect(err).toBeInstanceOf(BreakerTimeoutError);
        expect(Date.now() - start).toBeLessThan(500);
      }
    });
  });

  describe("Custom error classifier", () => {
    test("should use custom classifier when provided", async () => {
      const { breaker } = createTestSetup({
        failureThreshold: 2,
        errorClassifier: (err) => {
          // Custom: never count errors → circuit never opens
          return { shouldCount: false, shouldRetry: false };
        },
      });

      for (let i = 0; i < 10; i++) {
        try {
          await breaker.execute(async () => {
            throw new Error("always ignored");
          });
        } catch {
          // Expected
        }
      }

      const state = await breaker.getState();
      expect(state).toBe(CircuitState.CLOSED);
    });
  });

  describe("HALF_OPEN concurrency", () => {
    test("should route second request to fallback while trial is in progress", async () => {
      const { breaker, storeManager } = createTestSetup({
        failureThreshold: 1,
        timeoutMs: 5000,
        fallback: async () => ({ status: "fallback" }),
      });

      // Force to HALF_OPEN
      await storeManager.setState("test-service", CircuitState.HALF_OPEN);

      let trialResolve: (v: string) => void;
      const trialPromise = new Promise<string>((resolve) => {
        trialResolve = resolve;
      });

      // Start the trial request (will block until resolved)
      const trial = breaker.execute(() => trialPromise);

      // Second request should go to fallback immediately
      const fallbackResult = await breaker.execute(
        async () => ({ status: "should not reach" })
      );
      expect(fallbackResult).toEqual({ status: "fallback" });

      // Now resolve the trial
      trialResolve!("trial success");
      const trialResult = await trial;
      expect(trialResult).toBe("trial success");

      // Circuit should now be CLOSED
      const state = await breaker.getState();
      expect(state).toBe(CircuitState.CLOSED);
    });
  });

  describe("Audit log", () => {
    test("should write to breaker_events on state transitions", async () => {
      const { breaker, sqliteStore } = createTestSetup({ failureThreshold: 1 });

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

      // Check audit log
      const events = sqliteStore.db
        .query<{ name: string; event: string; layer: string }, []>(
          "SELECT name, event, layer FROM breaker_events ORDER BY id ASC"
        )
        .all();

      expect(events.length).toBeGreaterThan(0);
      const openEvent = events.find((e) => e.event === "OPEN");
      expect(openEvent).toBeDefined();
      expect(openEvent!.name).toBe("test-service");
      expect(openEvent!.layer).toBe("sqlite"); // No Redis in test
    });
  });

  describe("Stale transition rejection", () => {
    test("should not emit closed when store rejects a stale CLOSED transition", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const redisStore = {
        setStateIfFresh: async () => false,
        getState: async () => CircuitState.HALF_OPEN,
      } as unknown as RedisStore;
      const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);
      const emitter = new BreakerEventEmitter();
      const breaker = new CircuitBreaker(
        "test-service",
        {
          failureThreshold: 1,
          windowSecs: 60,
          resetTimeoutSecs: 10,
          timeoutMs: 5000,
        },
        storeManager,
        emitter
      );

      memoryStore.updateCache("test-service", CircuitState.HALF_OPEN);

      let closedEvent = false;
      emitter.on("closed", () => {
        closedEvent = true;
      });

      await breaker.execute(async () => "success");

      expect(closedEvent).toBe(false);
      expect(breaker.getStats().lastClosedAt).toBeUndefined();
    });
  });
});
