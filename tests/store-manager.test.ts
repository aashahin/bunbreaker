import { describe, test, expect, beforeEach } from "bun:test";
import { MemoryStore } from "../src/stores/memory.store";
import { SQLiteStore } from "../src/stores/sqlite.store";
import { StoreManager } from "../src/stores/store-manager";
import type { RedisStore } from "../src/stores/redis.store";
import { CircuitState } from "../src/types";

function createTestManager() {
  const memoryStore = new MemoryStore(7000);
  const sqliteStore = new SQLiteStore(":memory:");
  const storeManager = new StoreManager(null, sqliteStore, memoryStore);
  return { storeManager, memoryStore, sqliteStore };
}

describe("StoreManager", () => {
  describe("without Redis", () => {
    test("should default to CLOSED state", async () => {
      const { storeManager } = createTestManager();
      const state = await storeManager.getState("test");
      expect(state).toBe(CircuitState.CLOSED);
    });

    test("should set and get state via SQLite", async () => {
      const { storeManager } = createTestManager();

      await storeManager.setState("test", CircuitState.OPEN);
      const state = await storeManager.getState("test");
      expect(state).toBe(CircuitState.OPEN);
    });

    test("should increment and reset failures", async () => {
      const { storeManager } = createTestManager();

      const count1 = await storeManager.incrementFailure("test", 60);
      expect(count1).toBe(1);

      const count2 = await storeManager.incrementFailure("test", 60);
      expect(count2).toBe(2);

      await storeManager.resetFailures("test");
      const count3 = await storeManager.incrementFailure("test", 60);
      expect(count3).toBe(1);
    });
  });

  describe("store health", () => {
    test("should report sqlite as active layer without Redis", () => {
      const { storeManager } = createTestManager();
      const health = storeManager.getStoreHealth();

      expect(health.currentLayer).toBe("sqlite");
      expect(health.redis.open).toBe(false);
      expect(health.redis.failures).toBe(0);
      expect(health.redis.recoversAt).toBeNull();
    });
  });

  describe("memory cache", () => {
    test("should use memory cache when fresh", async () => {
      const { storeManager, memoryStore } = createTestManager();

      // Prime the memory cache
      memoryStore.updateCache("test", CircuitState.OPEN);

      const state = await storeManager.getState("test");
      expect(state).toBe(CircuitState.OPEN);
    });

    test("should not let fresh memory OPEN bypass reset timeout", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const storeManager = new StoreManager(null, sqliteStore, memoryStore);

      await storeManager.setState("test", CircuitState.OPEN, 1);

      const pastResetAt = Math.floor(Date.now() / 1000) - 10;
      sqliteStore.db.run(
        "UPDATE breaker_state SET reset_at = ?1 WHERE name = 'test'",
        [pastResetAt]
      );
      memoryStore.updateCache("test", CircuitState.OPEN, Date.now() - 10_000);

      const state = await storeManager.getState("test");
      expect(state).toBe(CircuitState.HALF_OPEN);
    });

    test("should consult Redis when cached OPEN reset time has passed", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const redisStore = {
        getState: async () => CircuitState.OPEN,
      } as unknown as RedisStore;
      const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);

      memoryStore.updateCache(
        "test",
        CircuitState.OPEN,
        Date.now() - 1_000,
        Date.now()
      );

      const state = await storeManager.getState("test");

      expect(state).toBe(CircuitState.OPEN);
    });

    test("should ignore stale cache updates", async () => {
      const { memoryStore } = createTestManager();

      memoryStore.updateCache("test", CircuitState.CLOSED, null, 200);
      memoryStore.updateCache("test", CircuitState.OPEN, null, 100);

      const state = await memoryStore.getState("test");
      expect(state).toBe(CircuitState.CLOSED);
    });

    test("should not keep local state when Redis rejects stale write", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const redisStore = {
        setStateIfFresh: async () => false,
        getState: async () => CircuitState.OPEN,
      } as unknown as RedisStore;
      const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);

      memoryStore.updateCache("test", CircuitState.CLOSED);

      await storeManager.setState("test", CircuitState.CLOSED);

      expect(memoryStore.hasFreshEntry("test")).toBe(false);
      expect(await storeManager.getState("test")).toBe(CircuitState.OPEN);
    });

    test("should not downgrade Redis-updated memory cache after successful Redis write", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      const redisStore = {
        setStateIfFresh: async () => {
          memoryStore.updateCache("test", CircuitState.OPEN, null, 2_000);
          return true;
        },
      } as unknown as RedisStore;
      const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);

      await storeManager.setState("test", CircuitState.OPEN);
      memoryStore.updateCache("test", CircuitState.CLOSED, null, 1_500);

      expect(await memoryStore.getState("test")).toBe(CircuitState.OPEN);
    });

    test("should continue through memory when SQLite setState throws", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      sqliteStore.setState = async () => {
        throw new Error("sqlite unavailable");
      };
      const storeManager = new StoreManager(null, sqliteStore, memoryStore);

      await expect(
        storeManager.setState("test", CircuitState.OPEN, 60)
      ).resolves.toBe(true);

      expect(await memoryStore.getState("test")).toBe(CircuitState.OPEN);
      expect(storeManager.getStoreHealth().currentLayer).toBe("memory");
    });

    test("should continue through memory when SQLite incrementFailure throws", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      sqliteStore.incrementFailure = async () => {
        throw new Error("sqlite unavailable");
      };
      const storeManager = new StoreManager(null, sqliteStore, memoryStore);

      const count = await storeManager.incrementFailure("test", 60);

      expect(count).toBe(1);
      expect(storeManager.getStoreHealth().currentLayer).toBe("memory");
    });

    test("should avoid Redis counts while a reset is pending", async () => {
      const memoryStore = new MemoryStore(7000);
      const sqliteStore = new SQLiteStore(":memory:");
      let redisResetCalls = 0;
      let redisIncrementCalls = 0;
      const redisStore = {
        resetFailures: async () => {
          redisResetCalls++;
          throw new Error("redis unavailable");
        },
        incrementFailure: async () => {
          redisIncrementCalls++;
          return 99;
        },
      } as unknown as RedisStore;
      const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);

      await storeManager.resetFailures("test");
      const count = await storeManager.incrementFailure("test", 60);

      expect(count).toBe(1);
      expect(redisResetCalls).toBeGreaterThan(0);
      expect(redisIncrementCalls).toBe(0);
    });
  });
});
