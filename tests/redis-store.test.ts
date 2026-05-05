import { afterEach, describe, expect, test } from "bun:test";
import { RedisStore } from "../src/stores/redis.store";
import { MemoryStore } from "../src/stores/memory.store";
import { CircuitState } from "../src/types";

const originalNow = Date.now;

afterEach(() => {
  Date.now = originalNow;
});

describe("RedisStore", () => {
  test("should use Redis-returned state versions instead of local Date.now", async () => {
    Date.now = () => 1234;

    const versions: number[] = [];
    const store = Object.create(RedisStore.prototype) as RedisStore & {
      ops: {
        send: (command: string, args: string[]) => Promise<[number, string]>;
        publish: () => Promise<void>;
      };
      sub: null;
      memoryStore: null;
      observedVersions: Map<string, number>;
    };

    store.ops = {
      send: async (_command, args) => {
        const state = args[5] as CircuitState;
        const updatedAt = versions.length === 0 ? 9_000 : 9_001;
        const payload = JSON.stringify({
          state,
          resetAt: state === CircuitState.OPEN ? updatedAt + 60_000 : null,
          updatedAt,
        });
        versions.push(updatedAt);
        return [1, payload];
      },
      publish: async () => {},
    };
    store.sub = null;
    store.memoryStore = null;
    store.observedVersions = new Map();

    await store.setStateIfFresh("test", CircuitState.OPEN, 60);
    await store.setStateIfFresh("test", CircuitState.CLOSED);

    expect(versions).toEqual([9_000, 9_001]);
  });

  test("should pass observed version when setting state", async () => {
    const current = JSON.stringify({
      state: CircuitState.OPEN,
      resetAt: Date.now() + 60_000,
      updatedAt: 123,
    });
    let expectedVersionArg: string | undefined;
    const store = Object.create(RedisStore.prototype) as RedisStore & {
      ops: {
        get: () => Promise<string>;
        send: (command: string, args: string[]) => Promise<[number, string]>;
        publish: () => Promise<void>;
      };
      memoryStore: null;
      observedVersions: Map<string, number>;
    };

    store.ops = {
      get: async () => current,
      send: async (_command, args) => {
        expectedVersionArg = args[7];
        return [
          1,
          JSON.stringify({
            state: CircuitState.HALF_OPEN,
            resetAt: null,
            updatedAt: 124,
          }),
        ];
      },
      publish: async () => {},
    };
    store.memoryStore = null;
    store.observedVersions = new Map();

    await store.getState("test");
    await store.setStateIfFresh("test", CircuitState.HALF_OPEN);

    expect(expectedVersionArg).toBe("123");
  });

  test("should re-read state when auto HALF_OPEN transition is rejected", async () => {
    const memoryStore = new MemoryStore(7000);
    const expiredOpen = JSON.stringify({
      state: CircuitState.OPEN,
      resetAt: Date.now() - 1_000,
      updatedAt: 100,
    });
    const newerOpen = JSON.stringify({
      state: CircuitState.OPEN,
      resetAt: Date.now() + 60_000,
      updatedAt: 200,
    });
    let getCalls = 0;

    const store = Object.create(RedisStore.prototype) as RedisStore & {
      ops: {
        get: () => Promise<string>;
        send: () => Promise<number>;
      };
      memoryStore: MemoryStore;
      observedVersions: Map<string, number>;
    };

    store.ops = {
      get: async () => {
        getCalls++;
        return getCalls === 1 ? expiredOpen : newerOpen;
      },
      send: async () => 0,
    };
    store.memoryStore = memoryStore;
    store.observedVersions = new Map();

    const state = await store.getState("test");

    expect(state).toBe(CircuitState.OPEN);
  });
});
