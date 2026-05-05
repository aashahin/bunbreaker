import { afterEach, describe, expect, test } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { BreakerEventEmitter } from "../src/events/emitter";
import { fetchWithBreaker } from "../src/fetch";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import { CircuitState, type BreakerConfig } from "../src/types";

const originalFetch = globalThis.fetch;

function createTestBreaker(configOverrides?: Partial<BreakerConfig>) {
  const memoryStore = new MemoryStore(7000);
  const sqliteStore = new SQLiteStore(":memory:");
  const storeManager = new StoreManager(null, sqliteStore, memoryStore);
  const emitter = new BreakerEventEmitter();

  const breaker = new CircuitBreaker(
    "fetch-service",
    {
      failureThreshold: 1,
      windowSecs: 60,
      resetTimeoutSecs: 10,
      timeoutMs: 5000,
      ...configOverrides,
    },
    storeManager,
    emitter
  );

  return { breaker };
}

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe("fetchWithBreaker", () => {
  test("should use per-fetch classifier for breaker failure counting", async () => {
    const { breaker } = createTestBreaker();

    globalThis.fetch = async () => new Response("missing", { status: 404 });

    await expect(
      fetchWithBreaker(
        breaker,
        "https://example.test/missing",
        undefined,
        {
          classifyError: () => ({
            shouldCount: true,
            shouldRetry: false,
          }),
        }
      )
    ).rejects.toThrow();

    expect(await breaker.getState()).toBe(CircuitState.OPEN);
  });

  test("should use per-fetch classifier for breaker-level retry decisions", async () => {
    const { breaker } = createTestBreaker({
      failureThreshold: 3,
      retry: {
        retries: 1,
        minTimeoutMs: 1,
        maxTimeoutMs: 1,
      },
    });

    let calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response("missing", { status: 404 });
    };

    await expect(
      fetchWithBreaker(
        breaker,
        "https://example.test/retry-404",
        undefined,
        {
          classifyError: () => ({
            shouldCount: true,
            shouldRetry: true,
          }),
        }
      )
    ).rejects.toThrow();

    expect(calls).toBe(2);
  });

  test("should honor per-fetch timeout override without per-fetch retry", async () => {
    const { breaker } = createTestBreaker({ timeoutMs: 5_000 });

    globalThis.fetch = async (_input, init) => {
      await new Promise((resolve, reject) => {
        init?.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")));
        setTimeout(resolve, 1_000);
      });
      return new Response("late", { status: 200 });
    };

    const start = Date.now();
    await expect(
      fetchWithBreaker(
        breaker,
        "https://example.test/slow",
        undefined,
        { timeoutMs: 20 }
      )
    ).rejects.toThrow("Operation timed out after 20ms");

    expect(Date.now() - start).toBeLessThan(500);
  });
});
