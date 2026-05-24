import { RedisClient } from "bun";
import { CircuitState } from "../types";
import type { BreakerStore, StateReadOptions, WindowCounts } from "./store.interface";
import type { MemoryStore } from "./memory.store";

const DEFAULT_REDIS_KEY_PREFIX = "bunbreaker";

interface RedisStateRecord {
  state: CircuitState;
  resetAt: number | null;
  updatedAt: number;
}

const LUA_SET_STATE_IF_FRESHER = `
  local expectedVersion = ARGV[3]
  local expectedState = ARGV[4]
  local current = redis.call("GET", KEYS[1])

  if expectedState and expectedState ~= "" then
    local currentState = "CLOSED"

    if current then
      local ok, decoded = pcall(cjson.decode, current)
      if ok and decoded["state"] then
        currentState = decoded["state"]
      else
        currentState = current
      end
    end

    if currentState ~= expectedState then
      return {0, current or ""}
    end
  end

  if expectedVersion and expectedVersion ~= "" then
    if not current then
      return {0, ""}
    end

    local ok, decoded = pcall(cjson.decode, current)
    if (not ok) or (not decoded["updatedAt"]) or tostring(decoded["updatedAt"]) ~= expectedVersion then
      return {0, current}
    end
  end

  local time = redis.call("TIME")
  local nowMs = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)
  local versionSeed = redis.call("GET", KEYS[3])

  if (not versionSeed) or tonumber(versionSeed) < nowMs then
    redis.call("SET", KEYS[3], nowMs)
  end

  if current then
    local ok, decoded = pcall(cjson.decode, current)
    if ok and decoded["updatedAt"] and tonumber(decoded["updatedAt"]) > tonumber(redis.call("GET", KEYS[3])) then
      redis.call("SET", KEYS[3], tonumber(decoded["updatedAt"]))
    end
  end

  local updatedAt = redis.call("INCR", KEYS[3])
  local ttlMs = tonumber(ARGV[2])
  local resetAt = cjson.null

  if ARGV[1] == "OPEN" and ttlMs and ttlMs > 0 then
    resetAt = updatedAt + ttlMs
  end

  local payload = cjson.encode({
    state = ARGV[1],
    resetAt = resetAt,
    updatedAt = updatedAt
  })

  redis.call("SET", KEYS[1], payload)
  redis.call("DEL", KEYS[2])
  return {1, payload}
`;

/**
 * Atomic failure increment using sorted set with sliding window.
 *
 * Operations: ZADD → ZREMRANGEBYSCORE → EXPIRE → ZCARD
 * All four commands execute atomically in a single Lua script,
 * preventing TOCTOU races under concurrent load.
 *
 * KEYS[1] = sorted set key
 * ARGV[1] = current timestamp (score)
 * ARGV[2] = unique member ID (timestamp-uuid)
 * ARGV[3] = window start timestamp (entries before this are pruned)
 * ARGV[4] = key TTL in seconds
 */
const LUA_INCREMENT_FAILURE = `
  redis.call("ZADD", KEYS[1], ARGV[1], ARGV[2])
  redis.call("ZREMRANGEBYSCORE", KEYS[1], "0", ARGV[3])
  redis.call("EXPIRE", KEYS[1], ARGV[4])
  return redis.call("ZCARD", KEYS[1])
`;

/**
 * Atomic success increment using sorted set with sliding window.
 *
 * KEYS[1] = sorted set key
 * ARGV[1] = current timestamp (score)
 * ARGV[2] = unique member ID
 * ARGV[3] = window start timestamp
 * ARGV[4] = key TTL in seconds
 */
const LUA_INCREMENT_SUCCESS = `
  redis.call("ZADD", KEYS[1], ARGV[1], ARGV[2])
  redis.call("ZREMRANGEBYSCORE", KEYS[1], "0", ARGV[3])
  redis.call("EXPIRE", KEYS[1], ARGV[4])
  return 1
`;

/**
 * Atomic window counts — prune both sets then count.
 *
 * KEYS[1] = failures sorted set key
 * KEYS[2] = successes sorted set key
 * ARGV[1] = window start timestamp
 *
 * Returns: [failures, successes]
 */
const LUA_GET_WINDOW_COUNTS = `
  redis.call("ZREMRANGEBYSCORE", KEYS[1], "0", ARGV[1])
  redis.call("ZREMRANGEBYSCORE", KEYS[2], "0", ARGV[1])
  local failures = redis.call("ZCARD", KEYS[1])
  local successes = redis.call("ZCARD", KEYS[2])
  return {failures, successes}
`;

/**
 * Distributed Redis store — primary store for multi-instance deployments.
 *
 * Uses two separate RedisClient instances:
 * - `ops` — all read/write commands + PUBLISH
 * - `sub` — dedicated SUBSCRIBE only (created via ops.duplicate())
 *
 * Failure window uses a sorted set for true sliding window accuracy.
 * State changes are broadcast via Pub/Sub for instant MemoryStore invalidation.
 *
 * All sorted set operations (increment, count) are atomic via Lua scripts
 * to prevent TOCTOU races under concurrent load.
 */
export class RedisStore implements BreakerStore {
  private ops: RedisClient;
  private sub: RedisClient | null = null;
  private memoryStore: MemoryStore | null = null;
  private readonly observedVersions = new Map<string, number>();
  private readonly keyPrefix: string;
  private readonly pubSubChannel: string;

  constructor(redisUrl: string, keyPrefix: string = DEFAULT_REDIS_KEY_PREFIX) {
    this.keyPrefix = normalizeRedisKeyPrefix(keyPrefix);
    this.pubSubChannel = this.key("state-change");
    this.ops = new RedisClient(redisUrl);
  }

  /**
   * Initialize the Pub/Sub subscriber and wire up the memory store for cache invalidation.
   */
  async init(memoryStore: MemoryStore): Promise<void> {
    this.memoryStore = memoryStore;

    // Create a dedicated subscriber connection via duplicate
    this.sub = await this.ops.duplicate();

    // Subscribe to state-change broadcasts from other instances
    await this.sub.subscribe(this.getPubSubChannel(), (message: string) => {
      try {
        const { name, state, resetAt, updatedAt } = JSON.parse(message) as {
          name: string;
          state: CircuitState;
          resetAt?: number | null;
          updatedAt?: number;
        };

        // Validate the state before caching
        if (!isValidCircuitState(state)) {
          console.warn(`[bunbreaker] Pub/Sub: invalid state "${state}" for "${name}"`);
          return;
        }

        // Fast path: update MemoryStore immediately (~1ms)
        if (this.memoryStore) {
          this.memoryStore.updateCache(
            name,
            state,
            resetAt ?? null,
            updatedAt ?? Date.now(),
            "redis"
          );
        }
      } catch {
        // Malformed Pub/Sub message — log for debugging
        console.warn("[bunbreaker] Malformed Pub/Sub message:", message);
      }
    });
  }

  async getState(
    name: string,
    options: StateReadOptions = {}
  ): Promise<CircuitState> {
    const key = this.key(`state:${name}`);
    const resetAtKey = this.key(`reset-at:${name}`);
    const value = await this.ops.get(key);

    if (!value) {
      this.observedVersions.delete(name);
      this.memoryStore?.updateCache(name, CircuitState.CLOSED, null);
      return CircuitState.CLOSED;
    }

    const record = await this.parseStateRecord(value, resetAtKey);

    if (!record) {
      this.observedVersions.delete(name);
      this.memoryStore?.updateCache(name, CircuitState.CLOSED, null);
      return CircuitState.CLOSED;
    }

    this.observedVersions.set(name, record.updatedAt);

    if (record.state === CircuitState.OPEN) {
      if (
        options.allowAutoHalfOpen !== false &&
        record.resetAt !== null &&
        Date.now() >= record.resetAt
      ) {
        const applied = await this.setStateIfFresh(
          name,
          CircuitState.HALF_OPEN,
          undefined,
          record.updatedAt,
          CircuitState.OPEN
        );
        if (applied) return CircuitState.HALF_OPEN;

        // A newer state won the race while this instance tried to auto-open
        // the trial window. Re-read once and return the winner.
        const latest = await this.ops.get(key);
        const latestRecord = latest
          ? await this.parseStateRecord(latest, resetAtKey)
          : null;

        if (latestRecord) {
          this.observedVersions.set(name, latestRecord.updatedAt);
          this.memoryStore?.updateCache(
            name,
            latestRecord.state,
            latestRecord.resetAt,
            latestRecord.updatedAt,
            "redis"
          );
          return latestRecord.state;
        }

        this.memoryStore?.invalidate(name);
        return CircuitState.OPEN;
      }

      this.memoryStore?.updateCache(
        name,
        CircuitState.OPEN,
        record.resetAt,
        record.updatedAt,
        "redis"
      );
      return CircuitState.OPEN;
    }

    this.memoryStore?.updateCache(
      name,
      record.state,
      record.resetAt,
      record.updatedAt,
      "redis"
    );
    return record.state;
  }

  private async parseStateRecord(
    value: string,
    resetAtKey: string
  ): Promise<RedisStateRecord | null> {
    try {
      const parsed = JSON.parse(value) as Partial<RedisStateRecord>;

      if (!parsed.state || !isValidCircuitState(parsed.state)) {
        return null;
      }

      const updatedAt =
        typeof parsed.updatedAt === "number" && Number.isFinite(parsed.updatedAt)
          ? parsed.updatedAt
          : Date.now();
      const resetAt =
        typeof parsed.resetAt === "number" && Number.isFinite(parsed.resetAt)
          ? parsed.resetAt
          : null;

      return { state: parsed.state, resetAt, updatedAt };
    } catch {
      if (!isValidCircuitState(value)) return null;

      return {
        state: value,
        resetAt:
          value === CircuitState.OPEN
            ? await readLegacyResetAt(this.ops, resetAtKey)
            : null,
        updatedAt: Date.now(),
      };
    }
  }

  async setState(
    name: string,
    state: CircuitState,
    ttl?: number,
    expectedState?: CircuitState
  ): Promise<boolean> {
    return this.setStateIfFresh(name, state, ttl, undefined, expectedState);
  }

  /**
   * Record a Redis state version observed through another path, such as the
   * MemoryStore Pub/Sub cache. This preserves CAS protection when StoreManager
   * serves a fresh Redis-origin state from memory.
   */
  observeVersion(name: string, version: number): void {
    if (!Number.isFinite(version)) return;

    const current = this.observedVersions.get(name);
    if (current === undefined || version > current) {
      this.observedVersions.set(name, version);
    }
  }

  /**
   * Set state only if the write is at least as fresh as Redis' current record.
   * Returns false when Redis rejected the write as stale.
   */
  async setStateIfFresh(
    name: string,
    state: CircuitState,
    ttl?: number,
    expectedVersion: number | null | undefined = this.observedVersions.get(name) ?? null,
    expectedState?: CircuitState
  ): Promise<boolean> {
    const effectiveExpectedVersion =
      expectedVersion === undefined
        ? this.observedVersions.get(name) ?? null
        : expectedVersion;
    const key = this.key(`state:${name}`);
    const resetAtKey = this.key(`reset-at:${name}`);
    const versionKey = this.key(`state-version:${name}`);

    const applied = await this.ops.send("EVAL", [
      LUA_SET_STATE_IF_FRESHER,
      "3",
      key,
      resetAtKey,
      versionKey,
      state,
      String(ttl && ttl > 0 ? ttl * 1000 : 0),
      effectiveExpectedVersion === null ? "" : String(effectiveExpectedVersion),
      expectedState ?? "",
    ]);

    const result = Array.isArray(applied) ? applied : null;
    if (!result || Number(result[0]) !== 1 || typeof result[1] !== "string") {
      return false;
    }

    const record = JSON.parse(result[1]) as RedisStateRecord;
    this.observedVersions.set(name, record.updatedAt);

    // Broadcast the state change so other instances update their MemoryStore
    await this.ops.publish(
      this.getPubSubChannel(),
      JSON.stringify({
        name,
        state: record.state,
        resetAt: record.resetAt,
        updatedAt: record.updatedAt,
      })
    );

    // Update local memory cache too
    if (this.memoryStore) {
      this.memoryStore.updateCache(
        name,
        record.state,
        record.resetAt,
        record.updatedAt,
        "redis"
      );
    }

    return true;
  }

  /**
   * Increment failure count atomically using a Lua script.
   *
   * The entire ZADD → ZREMRANGEBYSCORE → EXPIRE → ZCARD sequence runs
   * as a single atomic operation, preventing TOCTOU races under concurrent load.
   *
   * Uses crypto.randomUUID() for member uniqueness to avoid collisions
   * across instances running at the same millisecond.
   */
  async incrementFailure(name: string, windowSecs: number): Promise<number> {
    const now = Date.now();
    const windowStart = now - windowSecs * 1000;
    const key = this.key(`failures:${name}`);
    const memberId = `${now}-${crypto.randomUUID()}`;

    const count = await this.ops.send("EVAL", [
      LUA_INCREMENT_FAILURE,
      "1",
      key,
      String(now),
      memberId,
      String(windowStart),
      String(windowSecs + 1),
    ]);

    return Number(count);
  }

  /**
   * Reset both failure and success counts atomically with a single DEL command.
   */
  async resetFailures(name: string): Promise<void> {
    const failKey = this.key(`failures:${name}`);
    const successKey = this.key(`successes:${name}`);
    // Single DEL command for atomicity — both keys are deleted together
    await this.ops.send("DEL", [failKey, successKey]);
  }

  /**
   * Increment success count atomically using a Lua script.
   */
  async incrementSuccess(name: string, windowSecs: number): Promise<void> {
    const now = Date.now();
    const windowStart = now - windowSecs * 1000;
    const key = this.key(`successes:${name}`);
    const memberId = `${now}-${crypto.randomUUID()}`;

    await this.ops.send("EVAL", [
      LUA_INCREMENT_SUCCESS,
      "1",
      key,
      String(now),
      memberId,
      String(windowStart),
      String(windowSecs + 1),
    ]);
  }

  /**
   * Get failure and success counts atomically using a Lua script.
   *
   * Both sets are pruned and counted in a single atomic operation,
   * ensuring consistent point-in-time counts.
   */
  async getWindowCounts(name: string, windowSecs: number): Promise<WindowCounts> {
    const now = Date.now();
    const windowStart = now - windowSecs * 1000;
    const failKey = this.key(`failures:${name}`);
    const successKey = this.key(`successes:${name}`);

    const result = await this.ops.send("EVAL", [
      LUA_GET_WINDOW_COUNTS,
      "2",
      failKey,
      successKey,
      String(windowStart),
    ]) as [number, number] | null;

    if (!result || !Array.isArray(result)) {
      return { failures: 0, successes: 0 };
    }

    return {
      failures: Number(result[0]) || 0,
      successes: Number(result[1]) || 0,
    };
  }

  /**
   * Get the raw ops client for advanced operations (e.g., distributed locks).
   */
  getOpsClient(): RedisClient {
    return this.ops;
  }

  getKey(suffix: string): string {
    return this.key(suffix);
  }

  getPubSubChannel(): string {
    return this.pubSubChannel ?? `${DEFAULT_REDIS_KEY_PREFIX}:state-change`;
  }

  private key(suffix: string): string {
    const prefix = this.keyPrefix ?? DEFAULT_REDIS_KEY_PREFIX;
    return `${prefix}:${suffix.replace(/^:+/g, "")}`;
  }

  /**
   * Check if the Redis connection is alive.
   */
  get connected(): boolean {
    return this.ops.connected;
  }

  /**
   * Close both Redis connections.
   */
  close(): void {
    try {
      // Explicitly unsubscribe before closing to cleanly leave the channel
      this.sub?.unsubscribe();
    } catch {
      // Ignore unsubscribe errors
    }
    try {
      this.sub?.close();
    } catch {
      // Ignore close errors
    }
    try {
      this.ops.close();
    } catch {
      // Ignore close errors
    }
  }

}

// ─── Helpers ────────────────────────────────────────────────────────────────────────

const VALID_STATES = new Set(Object.values(CircuitState));

function isValidCircuitState(value: string): value is CircuitState {
  return VALID_STATES.has(value as CircuitState);
}

function normalizeRedisKeyPrefix(prefix: string): string {
  return prefix.replace(/:+$/g, "") || DEFAULT_REDIS_KEY_PREFIX;
}

async function readLegacyResetAt(
  client: RedisClient,
  resetAtKey: string
): Promise<number | null> {
  const resetAtRaw = await client.get(resetAtKey);
  const resetAt = resetAtRaw ? Number(resetAtRaw) : null;

  return resetAt !== null && Number.isFinite(resetAt) ? resetAt : null;
}
