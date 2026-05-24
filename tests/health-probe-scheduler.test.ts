import { afterEach, describe, expect, test } from "bun:test";
import { BreakerEventEmitter } from "../src/events/emitter";
import { HealthProbeScheduler } from "../src/health/probe-scheduler";
import type { StoreManager } from "../src/stores/store-manager";
import { StoreManager as RealStoreManager } from "../src/stores/store-manager";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { MemoryStore } from "../src/stores/memory.store";
import { CircuitState } from "../src/types";

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe("HealthProbeScheduler", () => {
  test("should not emit half_open when store rejects the transition", async () => {
    const store = {
      getState: async () => CircuitState.OPEN,
      setState: async () => false,
      getSQLiteStore: () => ({
        logEvent: () => {
          throw new Error("should not log");
        },
      }),
      getStoreHealth: () => ({ currentLayer: "redis" }),
      setProbeGate: () => {},
    } as unknown as StoreManager;
    const emitter = new BreakerEventEmitter();
    const scheduler = new HealthProbeScheduler(store, emitter);

    scheduler.registerProbe("test", {
      url: "https://example.test/health",
    });

    let halfOpenEvents = 0;
    emitter.on("half_open", () => {
      halfOpenEvents++;
    });

    globalThis.fetch = Object.assign(
      async () => new Response("ok", { status: 200 }),
      { preconnect: originalFetch.preconnect }
    ) as typeof fetch;

    await (scheduler as unknown as { runProbes: () => Promise<void> }).runProbes();

    expect(halfOpenEvents).toBe(0);
  });

  test("registered probes should gate expired OPEN state until probe succeeds", async () => {
    const sqliteStore = new SQLiteStore(":memory:");
    const memoryStore = new MemoryStore(7000);
    const store = new RealStoreManager(null, sqliteStore, memoryStore);
    const emitter = new BreakerEventEmitter();
    const scheduler = new HealthProbeScheduler(store, emitter);

    await store.setState("test", CircuitState.OPEN, 30);
    sqliteStore.db.run(
      `UPDATE breaker_state SET reset_at = unixepoch() - 1 WHERE name = ?1`,
      ["test"]
    );
    memoryStore.invalidate("test");

    scheduler.registerProbe("test", {
      url: "https://example.test/health",
    });

    await expect(store.getState("test")).resolves.toBe(CircuitState.OPEN);

    globalThis.fetch = Object.assign(
      async () => new Response("ok", { status: 200 }),
      { preconnect: originalFetch.preconnect }
    ) as typeof fetch;

    await (scheduler as unknown as { runProbes: () => Promise<void> }).runProbes();

    await expect(store.getState("test")).resolves.toBe(CircuitState.HALF_OPEN);
    store.close();
  });
});
