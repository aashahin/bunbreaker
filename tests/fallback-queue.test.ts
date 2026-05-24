import { describe, test, expect } from "bun:test";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { LocalEventQueue } from "../src/fallback/queue";

describe("LocalEventQueue", () => {
  function createTestQueue() {
    const sqliteStore = new SQLiteStore(":memory:");
    const queue = new LocalEventQueue(sqliteStore);
    return { queue, sqliteStore };
  }

  describe("enqueue and fetch", () => {
    test("should enqueue and fetch events in FIFO order", () => {
      const { queue } = createTestQueue();

      queue.enqueue("payment-api", { orderId: "1" });
      queue.enqueue("payment-api", { orderId: "2" });
      queue.enqueue("payment-api", { orderId: "3" });

      const events = queue.fetchPending("payment-api", 10);
      expect(events).toHaveLength(3);
      expect(JSON.parse(events[0]!.payload)).toEqual({ orderId: "1" });
      expect(JSON.parse(events[1]!.payload)).toEqual({ orderId: "2" });
      expect(JSON.parse(events[2]!.payload)).toEqual({ orderId: "3" });
    });

    test("should isolate events by service", () => {
      const { queue } = createTestQueue();

      queue.enqueue("service-a", { id: 1 });
      queue.enqueue("service-b", { id: 2 });

      const aEvents = queue.fetchPending("service-a", 10);
      const bEvents = queue.fetchPending("service-b", 10);

      expect(aEvents).toHaveLength(1);
      expect(bEvents).toHaveLength(1);
    });

    test("should respect limit parameter", () => {
      const { queue } = createTestQueue();

      for (let i = 0; i < 10; i++) {
        queue.enqueue("test", { id: i });
      }

      const events = queue.fetchPending("test", 3);
      expect(events).toHaveLength(3);
    });

    test("should reject enqueue when pending limit is reached", () => {
      const { queue } = createTestQueue();

      queue.enqueue("test", { id: 1 }, { maxPending: 1 });

      expect(() =>
        queue.enqueue("test", { id: 2 }, { maxPending: 1 })
      ).toThrow("pending limit reached");
      expect(queue.pendingCount("test")).toBe(1);
    });

    test("should reject enqueue when payload is too large", () => {
      const { queue } = createTestQueue();

      expect(() =>
        queue.enqueue("test", { value: "abcdef" }, { maxPayloadBytes: 8 })
      ).toThrow("payload too large");
      expect(queue.pendingCount("test")).toBe(0);
    });

    test("should purge expired pending events before enqueue", () => {
      const { queue, sqliteStore } = createTestQueue();

      queue.enqueue("test", { id: 1 });
      sqliteStore.db.run(
        `UPDATE event_queue SET created_at = unixepoch() - 100 WHERE service = ?1`,
        ["test"]
      );

      queue.enqueue("test", { id: 2 }, { pendingTtlSecs: 10 });

      const events = queue.fetchPending("test", 10);
      expect(events).toHaveLength(1);
      expect(JSON.parse(events[0]!.payload)).toEqual({ id: 2 });
    });
  });

  describe("markDelivered", () => {
    test("should mark event as delivered", () => {
      const { queue } = createTestQueue();

      queue.enqueue("test", { id: 1 });
      const [event] = queue.fetchPending("test", 1);

      queue.markDelivered(event!.id);

      // Should no longer appear in pending
      const pending = queue.fetchPending("test", 10);
      expect(pending).toHaveLength(0);
    });
  });

  describe("markFailed", () => {
    test("should increment attempts and schedule retry", () => {
      const { queue } = createTestQueue();

      queue.enqueue("test", { id: 1 });
      const [event] = queue.fetchPending("test", 1);

      queue.markFailed(event!.id, 1);

      // Event should not be immediately fetchable (next_retry is in the future)
      const pending = queue.fetchPending("test", 10);
      expect(pending).toHaveLength(0);
    });

    test("should mark as dead after 5 attempts", () => {
      const { queue } = createTestQueue();

      queue.enqueue("test", { id: 1 });
      const [event] = queue.fetchPending("test", 1);

      queue.markFailed(event!.id, 5);

      // Should be dead, not pending
      const pending = queue.fetchPending("test", 10);
      expect(pending).toHaveLength(0);
      expect(queue.deadCount("test")).toBe(1);
    });
  });

  describe("counts", () => {
    test("should count pending events", () => {
      const { queue } = createTestQueue();

      queue.enqueue("test", { id: 1 });
      queue.enqueue("test", { id: 2 });

      expect(queue.pendingCount("test")).toBe(2);
    });

    test("should count dead events", () => {
      const { queue } = createTestQueue();

      queue.enqueue("test", { id: 1 });
      const [event] = queue.fetchPending("test", 1);

      queue.markFailed(event!.id, 5); // Dead after 5

      expect(queue.deadCount("test")).toBe(1);
    });
  });
});
