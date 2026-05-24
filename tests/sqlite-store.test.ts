import { describe, test, expect } from "bun:test";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { CircuitState } from "../src/types";

describe("SQLiteStore", () => {
  describe("incrementFailure window", () => {
    test("should reset counter when window expires", async () => {
      const store = new SQLiteStore(":memory:");

      // Increment within the window
      const count1 = await store.incrementFailure("test", 60);
      expect(count1).toBe(1);

      const count2 = await store.incrementFailure("test", 60);
      expect(count2).toBe(2);

      // Simulate window expiry by backdating the 'updated' timestamp
      const pastTime = Math.floor(Date.now() / 1000) - 120; // 2 minutes ago
      store.db.run(
        "UPDATE breaker_state SET updated = ?1 WHERE name = 'test'",
        [pastTime]
      );

      // Now incrementing should reset (window expired)
      const count3 = await store.incrementFailure("test", 60);
      expect(count3).toBe(1);
    });

    test("should keep counting within active window", async () => {
      const store = new SQLiteStore(":memory:");

      for (let i = 1; i <= 5; i++) {
        const count = await store.incrementFailure("test", 60);
        expect(count).toBe(i);
      }
    });

    test("should anchor window to first failure, not last", async () => {
      const store = new SQLiteStore(":memory:");

      // Failure 1 at T=0
      const count1 = await store.incrementFailure("test", 60);
      expect(count1).toBe(1);

      // Simulate: failure 2 at T=59 (within window)
      // Don't backdate — just increment normally
      const count2 = await store.incrementFailure("test", 60);
      expect(count2).toBe(2);

      // Now backdate the window start (updated) to 61+ seconds ago
      // This simulates that the FIRST failure was >60s ago
      const pastTime = Math.floor(Date.now() / 1000) - 61;
      store.db.run(
        "UPDATE breaker_state SET updated = ?1 WHERE name = 'test'",
        [pastTime]
      );

      // Next increment should reset to 1 because window expired
      const count3 = await store.incrementFailure("test", 60);
      expect(count3).toBe(1);
    });
  });

  describe("state validation", () => {
    test("should return CLOSED for invalid state strings", async () => {
      const store = new SQLiteStore(":memory:");

      // Directly insert an invalid state
      store.db.run(
        `INSERT INTO breaker_state (name, state) VALUES ('test', 'INVALID_STATE')`
      );

      const state = await store.getState("test");
      expect(state).toBe(CircuitState.CLOSED);
    });

    test("should return valid states correctly", async () => {
      const store = new SQLiteStore(":memory:");

      await store.setState("test", CircuitState.OPEN);
      const state = await store.getState("test");
      expect(state).toBe(CircuitState.OPEN);
    });
  });

  describe("auto OPEN → HALF_OPEN transition via reset_at", () => {
    test("should return HALF_OPEN when reset_at has passed", async () => {
      const store = new SQLiteStore(":memory:");

      // Set OPEN with a TTL of 1 second
      await store.setState("test", CircuitState.OPEN, 1);

      // Immediately should still be OPEN
      const stateNow = await store.getState("test");
      expect(stateNow).toBe(CircuitState.OPEN);

      // Backdate reset_at to the past to simulate TTL expiry
      const pastResetAt = Math.floor(Date.now() / 1000) - 10;
      store.db.run(
        "UPDATE breaker_state SET reset_at = ?1 WHERE name = 'test'",
        [pastResetAt]
      );

      // Now should auto-transition to HALF_OPEN
      const stateAfter = await store.getState("test");
      expect(stateAfter).toBe(CircuitState.HALF_OPEN);

      // Calling again should still return HALF_OPEN (it was persisted)
      const stateAgain = await store.getState("test");
      expect(stateAgain).toBe(CircuitState.HALF_OPEN);
    });

    test("should NOT transition if reset_at is in the future", async () => {
      const store = new SQLiteStore(":memory:");

      // Set OPEN with a TTL of 60 seconds
      await store.setState("test", CircuitState.OPEN, 60);

      const state = await store.getState("test");
      expect(state).toBe(CircuitState.OPEN);
    });

    test("should set reset_at to null for non-OPEN states", async () => {
      const store = new SQLiteStore(":memory:");

      await store.setState("test", CircuitState.CLOSED);

      const row = store.db
        .query<{ reset_at: number | null }, [string]>(
          "SELECT reset_at FROM breaker_state WHERE name = ?1"
        )
        .get("test");

      expect(row?.reset_at).toBeNull();
    });
  });

  describe("compare-and-set transitions", () => {
    test("should allow only one concurrent expected-state transition", async () => {
      const store = new SQLiteStore(":memory:");

      const results = await Promise.allSettled(
        Array.from({ length: 5 }, () =>
          store.setState("test", CircuitState.OPEN, 60, CircuitState.CLOSED)
        )
      );

      expect(results).toHaveLength(5);
      expect(
        results.map((result) =>
          result.status === "fulfilled" ? result.value : "rejected"
        )
      ).toEqual([true, false, false, false, false]);
      expect(await store.getState("test")).toBe(CircuitState.OPEN);
    });
  });

  describe("audit retention", () => {
    test("should purge audit events older than the cutoff", () => {
      const store = new SQLiteStore(":memory:");
      const now = Math.floor(Date.now() / 1000);
      const oldTs = now - 10_000;

      store.logEvent("old", "OPEN");
      store.logEvent("fresh", "OPEN");
      store.db.run(
        "UPDATE breaker_events SET ts = ?1 WHERE name = 'old'",
        [oldTs]
      );

      expect(store.purgeAuditEvents(now - 1_000)).toBe(1);

      const remaining = store.db
        .query<{ name: string }, []>(
          "SELECT name FROM breaker_events ORDER BY name ASC"
        )
        .all();

      expect(remaining.map((row) => row.name)).toEqual(["fresh"]);
    });
  });
});
