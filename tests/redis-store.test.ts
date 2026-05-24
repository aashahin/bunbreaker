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
    const store = Object.create(RedisStore.prototype) as RedisStore;
    const internals = store as unknown as {
      ops: {
        send: (command: string, args: string[]) => Promise<[number, string]>;
        publish: () => Promise<void>;
      };
      sub: null;
      memoryStore: null;
      observedVersions: Map<string, number>;
    };

    internals.ops = {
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
    internals.sub = null;
    internals.memoryStore = null;
    internals.observedVersions = new Map();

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
    const store = Object.create(RedisStore.prototype) as RedisStore;
    const internals = store as unknown as {
      ops: {
        get: () => Promise<string>;
        send: (command: string, args: string[]) => Promise<[number, string]>;
        publish: () => Promise<void>;
      };
      memoryStore: null;
      observedVersions: Map<string, number>;
    };

    internals.ops = {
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
    internals.memoryStore = null;
    internals.observedVersions = new Map();

    await store.getState("test");
    await store.setStateIfFresh("test", CircuitState.HALF_OPEN);

    expect(expectedVersionArg).toBe("123");
  });

  test("should namespace Redis keys and Pub/Sub channel", async () => {
    let stateKey: string | undefined;
    let resetAtKey: string | undefined;
    let versionKey: string | undefined;
    let channel: string | undefined;
    const store = Object.create(RedisStore.prototype) as RedisStore;
    const internals = store as unknown as {
      ops: {
        send: (command: string, args: string[]) => Promise<[number, string]>;
        publish: (channel: string) => Promise<void>;
      };
      memoryStore: null;
      observedVersions: Map<string, number>;
      keyPrefix: string;
      pubSubChannel: string;
    };

    internals.ops = {
      send: async (_command, args) => {
        stateKey = args[2];
        resetAtKey = args[3];
        versionKey = args[4];
        return [
          1,
          JSON.stringify({
            state: CircuitState.OPEN,
            resetAt: Date.now() + 60_000,
            updatedAt: 123,
          }),
        ];
      },
      publish: async (publishedChannel) => {
        channel = publishedChannel;
      },
    };
    internals.memoryStore = null;
    internals.observedVersions = new Map();
    internals.keyPrefix = "tenant-a";
    internals.pubSubChannel = "tenant-a:state-change";

    await store.setStateIfFresh("checkout", CircuitState.OPEN, 60);

    expect(stateKey).toBe("tenant-a:state:checkout");
    expect(resetAtKey).toBe("tenant-a:reset-at:checkout");
    expect(versionKey).toBe("tenant-a:state-version:checkout");
    expect(channel).toBe("tenant-a:state-change");
    expect(store.getKey("replay-lock:checkout")).toBe(
      "tenant-a:replay-lock:checkout"
    );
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

    const store = Object.create(RedisStore.prototype) as RedisStore;
    const internals = store as unknown as {
      ops: {
        get: () => Promise<string>;
        send: () => Promise<number>;
      };
      memoryStore: MemoryStore;
      observedVersions: Map<string, number>;
    };

    internals.ops = {
      get: async () => {
        getCalls++;
        return getCalls === 1 ? expiredOpen : newerOpen;
      },
      send: async () => 0,
    };
    internals.memoryStore = memoryStore;
    internals.observedVersions = new Map();

    const state = await store.getState("test");

    expect(state).toBe(CircuitState.OPEN);
  });
});
