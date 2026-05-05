import { describe, test, expect } from "bun:test";
import { BreakerEventEmitter } from "../src/events/emitter";
import type { BreakerEvent } from "../src/types";

describe("BreakerEventEmitter", () => {
  describe("on / emit", () => {
    test("should call named handler on matching event", async () => {
      const emitter = new BreakerEventEmitter();
      let received: BreakerEvent | null = null;

      emitter.on("opened", (event) => {
        received = event;
      });

      await emitter.emit({
        type: "opened",
        name: "test",
        failures: 5,
        ts: Date.now(),
      });

      expect(received).not.toBeNull();
      expect(received!.type).toBe("opened");
    });

    test("should NOT call handler for non-matching events", async () => {
      const emitter = new BreakerEventEmitter();
      let called = false;

      emitter.on("opened", () => {
        called = true;
      });

      await emitter.emit({
        type: "closed",
        name: "test",
        ts: Date.now(),
      });

      expect(called).toBe(false);
    });

    test("should call wildcard handler for all events", async () => {
      const emitter = new BreakerEventEmitter();
      const events: string[] = [];

      emitter.on("*", (event) => {
        events.push(event.type);
      });

      await emitter.emit({ type: "opened", name: "test", failures: 3, ts: Date.now() });
      await emitter.emit({ type: "closed", name: "test", ts: Date.now() });
      await emitter.emit({ type: "half_open", name: "test", ts: Date.now() });

      expect(events).toEqual(["opened", "closed", "half_open"]);
    });

    test("should support multiple handlers per event", async () => {
      const emitter = new BreakerEventEmitter();
      let count = 0;

      emitter.on("opened", () => { count++; });
      emitter.on("opened", () => { count++; });
      emitter.on("opened", () => { count++; });

      await emitter.emit({ type: "opened", name: "test", failures: 1, ts: Date.now() });

      expect(count).toBe(3);
    });

    test("should not throw if handler throws", async () => {
      const emitter = new BreakerEventEmitter();
      let secondHandlerCalled = false;

      emitter.on("opened", () => {
        throw new Error("Handler error");
      });
      emitter.on("opened", () => {
        secondHandlerCalled = true;
      });

      // Should not throw
      await emitter.emit({ type: "opened", name: "test", failures: 1, ts: Date.now() });

      // Second handler should still run (allSettled)
      expect(secondHandlerCalled).toBe(true);
    });
  });

  describe("off", () => {
    test("should remove a specific handler", async () => {
      const emitter = new BreakerEventEmitter();
      let count = 0;

      const handler = () => { count++; };
      emitter.on("opened", handler);
      emitter.off("opened", handler);

      await emitter.emit({ type: "opened", name: "test", failures: 1, ts: Date.now() });

      expect(count).toBe(0);
    });
  });

  describe("clear", () => {
    test("should remove all handlers", async () => {
      const emitter = new BreakerEventEmitter();
      let count = 0;

      emitter.on("opened", () => { count++; });
      emitter.on("closed", () => { count++; });
      emitter.on("*", () => { count++; });

      emitter.clear();

      await emitter.emit({ type: "opened", name: "test", failures: 1, ts: Date.now() });
      await emitter.emit({ type: "closed", name: "test", ts: Date.now() });

      expect(count).toBe(0);
    });
  });

  describe("once", () => {
    test("should fire handler only once then auto-remove", async () => {
      const emitter = new BreakerEventEmitter();
      let count = 0;

      emitter.once("opened", () => { count++; });

      await emitter.emit({ type: "opened", name: "test", failures: 1, ts: Date.now() });
      await emitter.emit({ type: "opened", name: "test", failures: 2, ts: Date.now() });

      expect(count).toBe(1);
    });

    test("should support chaining with once()", () => {
      const emitter = new BreakerEventEmitter();

      const result = emitter
        .once("opened", () => {})
        .once("closed", () => {});

      expect(result).toBe(emitter);
    });
  });

  describe("chaining", () => {
    test("should support chained .on() calls", () => {
      const emitter = new BreakerEventEmitter();

      const result = emitter
        .on("opened", () => {})
        .on("closed", () => {})
        .on("*", () => {});

      expect(result).toBe(emitter);
    });
  });
});
