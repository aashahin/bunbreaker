import { describe, test, expect } from "bun:test";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { MemoryStore } from "../src/stores/memory.store";
import { StoreManager } from "../src/stores/store-manager";
import { LocalEventQueue } from "../src/fallback/queue";
import { EventReplayer } from "../src/fallback/replayer";
import { CircuitState } from "../src/types";

function createTestSetup() {
  const memoryStore = new MemoryStore(7000);
  const sqliteStore = new SQLiteStore(":memory:");
  const storeManager = new StoreManager(null, sqliteStore, memoryStore);
  const queue = new LocalEventQueue(sqliteStore);
  return { storeManager, queue, sqliteStore, memoryStore };
}

describe("EventReplayer", () => {
  describe("replay", () => {
    test("should replay pending events in order", async () => {
      const { storeManager, queue } = createTestSetup();
      const replayer = new EventReplayer(storeManager, queue, {
        batchSize: 50,
        batchDelayMs: 0,
        maxJitterMs: 0, // No jitter for tests
        lockTtlSecs: 30,
      });

      // Enqueue events
      queue.enqueue("test-service", { orderId: "1" });
      queue.enqueue("test-service", { orderId: "2" });
      queue.enqueue("test-service", { orderId: "3" });

      const delivered: unknown[] = [];
      await replayer.replay("test-service", async (payload) => {
        delivered.push(payload);
      });

      expect(delivered).toEqual([
        { orderId: "1" },
        { orderId: "2" },
        { orderId: "3" },
      ]);

      // All should be marked delivered
      expect(queue.pendingCount("test-service")).toBe(0);
    });

    test("should mark failed events and schedule future retry", async () => {
      const { storeManager, queue } = createTestSetup();
      const replayer = new EventReplayer(storeManager, queue, {
        batchSize: 50,
        batchDelayMs: 0,
        maxJitterMs: 0,
        lockTtlSecs: 30,
      });

      queue.enqueue("test-service", { orderId: "fail" });

      let callCount = 0;
      await replayer.replay("test-service", async () => {
        callCount++;
        throw new Error("Handler failed");
      });

      // Should have been called once
      expect(callCount).toBe(1);

      // Event is still 'pending' status but next_retry is in the future,
      // so fetchPending (which filters by next_retry <= now) returns nothing
      const fetchable = queue.fetchPending("test-service", 10);
      expect(fetchable).toHaveLength(0);

      // But the event still exists as pending (pendingCount doesn't filter by next_retry)
      expect(queue.pendingCount("test-service")).toBe(1);

      // Not dead yet (only 1 attempt)
      expect(queue.deadCount("test-service")).toBe(0);
    });

    test("should do nothing when no pending events exist", async () => {
      const { storeManager, queue } = createTestSetup();
      const replayer = new EventReplayer(storeManager, queue, {
        batchSize: 50,
        batchDelayMs: 0,
        maxJitterMs: 0,
        lockTtlSecs: 30,
      });

      let callCount = 0;
      await replayer.replay("test-service", async () => {
        callCount++;
      });

      expect(callCount).toBe(0);
    });

    test("should process in batches", async () => {
      const { storeManager, queue } = createTestSetup();
      const replayer = new EventReplayer(storeManager, queue, {
        batchSize: 2,
        batchDelayMs: 0,
        maxJitterMs: 0,
        lockTtlSecs: 30,
      });

      // Enqueue 5 events
      for (let i = 0; i < 5; i++) {
        queue.enqueue("test-service", { id: i });
      }

      const delivered: unknown[] = [];
      await replayer.replay("test-service", async (payload) => {
        delivered.push(payload);
      });

      expect(delivered).toHaveLength(5);
      expect(queue.pendingCount("test-service")).toBe(0);
    });

    test("should stop replaying when circuit reopens mid-batch", async () => {
      const { storeManager, queue, sqliteStore } = createTestSetup();
      const replayer = new EventReplayer(storeManager, queue, {
        batchSize: 50,
        batchDelayMs: 0,
        maxJitterMs: 0,
        lockTtlSecs: 30,
      });

      queue.enqueue("test-service", { id: 1 });
      queue.enqueue("test-service", { id: 2 });

      const delivered: unknown[] = [];
      await replayer.replay("test-service", async (payload) => {
        delivered.push(payload);
        await storeManager.setState("test-service", CircuitState.OPEN, 60);
      });

      expect(delivered).toEqual([{ id: 1 }]);

      const rows = sqliteStore.db
        .query<{ status: string }, []>(
          `SELECT status FROM event_queue ORDER BY id ASC`
        )
        .all();

      expect(rows.map((row) => row.status)).toEqual(["delivered", "pending"]);
    });

    test("should timeout a stuck handler and keep replay moving", async () => {
      const { storeManager, queue } = createTestSetup();
      const originalWarn = console.warn;
      console.warn = () => {};

      try {
        const replayer = new EventReplayer(storeManager, queue, {
          batchSize: 50,
          batchDelayMs: 0,
          maxJitterMs: 0,
          lockTtlSecs: 30,
          handlerTimeoutMs: 20,
        });

        queue.enqueue("test-service", { orderId: "stuck" });

        const start = Date.now();
        await replayer.replay("test-service", async () => {
          await new Promise(() => {
            // Simulate a handler whose network call never settles.
          });
        });

        expect(Date.now() - start).toBeLessThan(500);
        expect(queue.pendingCount("test-service")).toBe(1);
        expect(queue.fetchPending("test-service", 10)).toHaveLength(0);
      } finally {
        console.warn = originalWarn;
      }
    });
  });

  describe("SQLite locking", () => {
    test("should prevent concurrent replay on same service", async () => {
      const { storeManager, queue } = createTestSetup();

      queue.enqueue("test-service", { id: 1 });
      queue.enqueue("test-service", { id: 2 });

      const replayer1 = new EventReplayer(storeManager, queue, {
        batchSize: 50,
        batchDelayMs: 0,
        maxJitterMs: 0,
        lockTtlSecs: 30,
      });

      const replayer2 = new EventReplayer(storeManager, queue, {
        batchSize: 50,
        batchDelayMs: 0,
        maxJitterMs: 0,
        lockTtlSecs: 30,
      });

      const delivered1: unknown[] = [];
      const delivered2: unknown[] = [];

      // Race both replayers — only one should acquire the lock
      await Promise.all([
        replayer1.replay("test-service", async (payload) => {
          delivered1.push(payload);
        }),
        replayer2.replay("test-service", async (payload) => {
          delivered2.push(payload);
        }),
      ]);

      // Total delivered should be 2 (one replayer got the lock, the other was skipped)
      const totalDelivered = delivered1.length + delivered2.length;
      expect(totalDelivered).toBe(2);

      // One of them should have 0 (didn't get the lock)
      expect(
        delivered1.length === 0 || delivered2.length === 0
      ).toBe(true);
    });
  });

  describe("config validation", () => {
    test("should reject invalid replayer config", () => {
      const { storeManager, queue } = createTestSetup();

      expect(() => new EventReplayer(storeManager, queue, {
        batchSize: 0,
      })).toThrow("batchSize must be an integer > 0");

      expect(() => new EventReplayer(storeManager, queue, {
        lockTtlSecs: 0,
      })).toThrow("lockTtlSecs must be an integer > 0");

      expect(() => new EventReplayer(storeManager, queue, {
        handlerTimeoutMs: -1,
      })).toThrow("handlerTimeoutMs must be an integer >= 0");
    });
  });
});
