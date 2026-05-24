import { describe, expect, test } from "bun:test";
import { createBreaker, BunbreakerShutdownError } from "../src/index";

describe("Bunbreaker lifecycle", () => {
  test("SQLite startup failures should fail fast by default", async () => {
    await expect(
      createBreaker({
        sqlite: { path: "/proc/bunbreaker.db" },
      })
    ).rejects.toThrow("SQLite initialization failed");
  });

  test("SQLite in-memory fallback should require explicit opt-in", async () => {
    const originalWarn = console.warn;
    console.warn = () => {};
    try {
      const cb = await createBreaker({
        sqlite: {
          path: "/proc/bunbreaker.db",
          allowInMemoryFallback: true,
        },
      });
      expect(cb.health().currentLayer).toBe("sqlite");
      await cb.shutdown();
    } finally {
      console.warn = originalWarn;
    }
  });

  test("SQLite retention settings should be validated", async () => {
    await expect(
      createBreaker({
        sqlite: {
          path: ":memory:",
          auditRetentionSecs: -1,
        },
      })
    ).rejects.toThrow("sqlite.auditRetentionSecs must be an integer >= 0");

    await expect(
      createBreaker({
        sqlite: {
          path: ":memory:",
          deliveredRetentionSecs: 1.5,
        },
      })
    ).rejects.toThrow("sqlite.deliveredRetentionSecs must be an integer >= 0");

    await expect(
      createBreaker({
        sqlite: {
          path: ":memory:",
          deadRetentionSecs: -1,
        },
      })
    ).rejects.toThrow("sqlite.deadRetentionSecs must be an integer >= 0");
  });

  test("Redis key prefix should be validated", async () => {
    await expect(
      createBreaker({
        sqlite: { path: ":memory:" },
        redisKeyPrefix: "   ",
      })
    ).rejects.toThrow("redisKeyPrefix must be a non-empty string");
  });

  test("repeated equivalent breaker configs should not warn", async () => {
    const originalWarn = console.warn;
    const warnings: unknown[][] = [];
    console.warn = (...args: unknown[]) => {
      warnings.push(args);
    };

    try {
      const cb = await createBreaker({
        sqlite: { path: ":memory:" },
      });

      cb.for("svc", {
        failureThreshold: 1,
        windowSecs: 60,
        resetTimeoutSecs: 10,
        timeoutMs: 1000,
      });
      cb.for("svc", {
        timeoutMs: 1000,
        resetTimeoutSecs: 10,
        windowSecs: 60,
        failureThreshold: 1,
      });
      cb.for("svc", {
        failureThreshold: 2,
        windowSecs: 60,
        resetTimeoutSecs: 10,
        timeoutMs: 1000,
      });
      cb.for("svc", {
        failureThreshold: 3,
        windowSecs: 60,
        resetTimeoutSecs: 10,
        timeoutMs: 1000,
      });

      expect(warnings).toHaveLength(1);
      expect(String(warnings[0]?.[0])).toContain("already exists");

      await cb.shutdown();
    } finally {
      console.warn = originalWarn;
    }
  });

  test("shutdown should be idempotent and block instance APIs", async () => {
    const cb = await createBreaker({
      sqlite: { path: ":memory:" },
      probeSchedule: "* * * * *",
    });

    await cb.shutdown();
    await cb.shutdown();

    expect(() =>
      cb.for("svc", {
        failureThreshold: 1,
        windowSecs: 60,
        resetTimeoutSecs: 10,
        timeoutMs: 1000,
      })
    ).toThrow(BunbreakerShutdownError);
    expect(() => cb.probe("svc", { url: "https://example.test" })).toThrow(
      BunbreakerShutdownError
    );
    expect(() => cb.health()).toThrow(BunbreakerShutdownError);
    expect(() => cb.replayer()).toThrow(BunbreakerShutdownError);
    await expect(cb.diagnostics()).rejects.toBeInstanceOf(
      BunbreakerShutdownError
    );
    await expect(cb.maintenance()).rejects.toBeInstanceOf(
      BunbreakerShutdownError
    );
  });

  test("shutdown should block existing breaker execution", async () => {
    const cb = await createBreaker({
      sqlite: { path: ":memory:" },
      probeSchedule: "* * * * *",
    });
    const breaker = cb.for("svc", {
      failureThreshold: 1,
      windowSecs: 60,
      resetTimeoutSecs: 10,
      timeoutMs: 1000,
    });

    await cb.shutdown();

    await expect(breaker.execute(async () => "ok")).rejects.toBeInstanceOf(
      BunbreakerShutdownError
    );
    await expect(breaker.getState()).rejects.toBeInstanceOf(
      BunbreakerShutdownError
    );
  });
});
