import { afterEach, describe, expect, test } from "bun:test";
import { BreakerEventEmitter } from "../src/events/emitter";
import { HealthProbeScheduler } from "../src/health/probe-scheduler";
import type { StoreManager } from "../src/stores/store-manager";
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

    globalThis.fetch = async () => new Response("ok", { status: 200 });

    await (scheduler as unknown as { runProbes: () => Promise<void> }).runProbes();

    expect(halfOpenEvents).toBe(0);
  });
});
