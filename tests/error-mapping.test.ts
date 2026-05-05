import { describe, test, expect } from "bun:test";
import { CircuitBreaker } from "../src/circuit-breaker";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import { BreakerEventEmitter } from "../src/events/emitter";
import {
  CircuitState,
  CircuitOpenError,
  BreakerTimeoutError,
} from "../src/types";
import type { BreakerConfig, BreakerContext } from "../src/types";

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

describe("Error mapping", () => {
  test("should pass errors through errorMapper when configured", async () => {
    class AppError extends Error {
      constructor(
        message: string,
        public readonly code: string
      ) {
        super(message);
        this.name = "AppError";
      }
    }

    const { breaker } = createTestSetup({
      failureThreshold: 1,
      errorMapper: (err, ctx) => {
        if (err instanceof CircuitOpenError) {
          return new AppError(
            `${ctx.name} is unavailable`,
            "SERVICE_UNAVAILABLE"
          );
        }
        return new AppError("unexpected", "UNKNOWN");
      },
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

    // Second request should get mapped CircuitOpenError
    try {
      await breaker.execute(async () => "never");
      expect.unreachable("should have thrown");
    } catch (err) {
      expect(err).toBeInstanceOf(AppError);
      expect((err as AppError).code).toBe("SERVICE_UNAVAILABLE");
      expect((err as AppError).message).toBe("test-service is unavailable");
    }
  });

  test("should include breaker context in errorMapper call", async () => {
    let capturedContext: BreakerContext | null = null;

    const { breaker } = createTestSetup({
      failureThreshold: 5,
      errorMapper: (err, ctx) => {
        capturedContext = ctx;
        return err instanceof Error ? err : new Error(String(err));
      },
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

    expect(capturedContext).not.toBeNull();
    expect(capturedContext!.name).toBe("test-service");
    expect(capturedContext!.state).toBe(CircuitState.CLOSED);
    expect(capturedContext!.config.failureThreshold).toBe(5);
  });

  test("should fall back to original error if errorMapper throws", async () => {
    const { breaker } = createTestSetup({
      failureThreshold: 5,
      errorMapper: () => {
        throw new Error("mapper crash");
      },
    });

    try {
      await breaker.execute(async () => {
        const err = new Error("original error");
        (err as any).status = 500;
        throw err;
      });
    } catch (err) {
      expect((err as Error).message).toBe("original error");
    }
  });
});

describe("executeWithAbort", () => {
  test("should pass AbortSignal to the function", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 5000 });

    let receivedSignal: AbortSignal | null = null;

    await breaker.executeWithAbort(async (signal) => {
      receivedSignal = signal;
      return "done";
    });

    expect(receivedSignal).not.toBeNull();
    expect(receivedSignal!.aborted).toBe(false);
  });

  test("should abort the signal on timeout", async () => {
    const { breaker } = createTestSetup({ timeoutMs: 50 });

    try {
      await breaker.executeWithAbort(async (signal) => {
        await new Promise((resolve) => setTimeout(resolve, 500));
        return "never";
      });
    } catch (err) {
      expect(err).toBeInstanceOf(BreakerTimeoutError);
    }
  });
});
