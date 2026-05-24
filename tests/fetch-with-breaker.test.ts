import { afterEach, describe, expect, test } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { BreakerEventEmitter } from "../src/events/emitter";
import { fetchWithBreaker } from "../src/fetch";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import {
  BreakerTimeoutError,
  CircuitState,
  type BreakerConfig,
} from "../src/types";

const originalFetch = globalThis.fetch;

function installFetchMock(
  fn: (
    input: Parameters<typeof fetch>[0],
    init?: Parameters<typeof fetch>[1]
  ) => Promise<Response>
): void {
  globalThis.fetch = Object.assign(fn, {
    preconnect: originalFetch.preconnect,
  }) as typeof fetch;
}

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

    installFetchMock(async () => new Response("missing", { status: 404 }));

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
    installFetchMock(async () => {
      calls++;
      return new Response("missing", { status: 404 });
    });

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

    installFetchMock(async (_input, init) => {
      await new Promise((resolve, reject) => {
        init?.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")));
        setTimeout(resolve, 1_000);
      });
      return new Response("late", { status: 200 });
    });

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

  test("should track retries from per-fetch retry config", async () => {
    const { breaker } = createTestBreaker({ failureThreshold: 3 });
    const retryAttempts: number[] = [];
    let calls = 0;

    installFetchMock(async () => {
      calls++;
      return new Response("unavailable", { status: 503 });
    });

    await expect(
      fetchWithBreaker(
        breaker,
        "https://example.test/retry-503",
        undefined,
        {
          retry: {
            retries: 2,
            minTimeoutMs: 1,
            maxTimeoutMs: 1,
            onRetry: (_err, attempt) => retryAttempts.push(attempt),
          },
        }
      )
    ).rejects.toThrow();

    expect(calls).toBe(3);
    expect(retryAttempts).toEqual([1, 2]);
    expect(breaker.getStats().retryCount).toBe(2);
  });

  test("should retry abortable fetch timeouts", async () => {
    const { breaker } = createTestBreaker({ failureThreshold: 3 });
    let calls = 0;

    installFetchMock(async (_input, init) => {
      calls++;
      return new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => {
          reject(new DOMException("aborted", "AbortError"));
        });
      });
    });

    await expect(
      fetchWithBreaker(
        breaker,
        "https://example.test/timeout",
        undefined,
        {
          timeoutMs: 20,
          retry: {
            retries: 2,
            minTimeoutMs: 1,
            maxTimeoutMs: 1,
          },
        }
      )
    ).rejects.toBeInstanceOf(BreakerTimeoutError);

    expect(calls).toBe(3);
    expect(breaker.getStats().retryCount).toBe(2);
  });

  test("should not count caller-aborted fetches as breaker failures", async () => {
    const { breaker } = createTestBreaker({ failureThreshold: 1 });
    const controller = new AbortController();

    installFetchMock(async (_input, init) => {
      return new Promise<Response>((_resolve, reject) => {
        if (init?.signal?.aborted) {
          reject(new DOMException("caller aborted", "AbortError"));
          return;
        }

        init?.signal?.addEventListener("abort", () => {
          reject(new DOMException("caller aborted", "AbortError"));
        });
      });
    });

    const request = fetchWithBreaker(
      breaker,
      "https://example.test/caller-abort",
      { signal: controller.signal }
    );
    await Promise.resolve();
    controller.abort();

    await expect(request).rejects.toBeInstanceOf(DOMException);
    expect(breaker.getStats().failureCount).toBe(0);
    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });

  test("should not retry caller-aborted fetches", async () => {
    const { breaker } = createTestBreaker({ failureThreshold: 1 });
    const controller = new AbortController();
    let calls = 0;

    installFetchMock(async (_input, init) => {
      calls++;
      return new Promise<Response>((_resolve, reject) => {
        if (init?.signal?.aborted) {
          reject(new DOMException("caller aborted", "AbortError"));
          return;
        }

        init?.signal?.addEventListener("abort", () => {
          reject(new DOMException("caller aborted", "AbortError"));
        });
      });
    });

    const request = fetchWithBreaker(
      breaker,
      "https://example.test/caller-abort-retry",
      { signal: controller.signal },
      {
        retry: {
          retries: 3,
          minTimeoutMs: 1,
          maxTimeoutMs: 1,
        },
      }
    );
    await Promise.resolve();
    controller.abort();

    await expect(request).rejects.toBeInstanceOf(DOMException);
    expect(calls).toBe(1);
    expect(breaker.getStats().failureCount).toBe(0);
    expect(breaker.getStats().retryCount).toBe(0);
    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });

  test("should pass through directly when breaker is disabled", async () => {
    const { breaker } = createTestBreaker({
      enabled: false,
      failureThreshold: 1,
    });
    let calls = 0;

    installFetchMock(async () => {
      calls++;
      return new Response("unavailable", { status: 503 });
    });

    const response = await fetchWithBreaker(
      breaker,
      "https://example.test/disabled",
      undefined,
      {
        timeoutMs: 1,
        retry: {
          retries: 3,
          minTimeoutMs: 1,
          maxTimeoutMs: 1,
        },
      }
    );

    expect(response.status).toBe(503);
    expect(calls).toBe(1);
    expect(breaker.getStats().successCount).toBe(1);
    expect(breaker.getStats().failureCount).toBe(0);
    expect(breaker.getStats().retryCount).toBe(0);
    expect(await breaker.getState()).toBe(CircuitState.CLOSED);
  });
});
