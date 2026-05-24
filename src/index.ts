import type {
  CreateBreakerConfig,
  BreakerConfig,
  StoreHealth,
  SQLiteConfig,
  ProbeConfig,
  ReplayerConfig,
} from "./types";
import { BunbreakerShutdownError, CircuitState } from "./types";
import { CircuitBreaker } from "./circuit-breaker";
import { RedisStore } from "./stores/redis.store";
import { SQLiteStore } from "./stores/sqlite.store";
import { MemoryStore } from "./stores/memory.store";
import { StoreManager } from "./stores/store-manager";
import { BreakerEventEmitter } from "./events/emitter";
import { HealthProbeScheduler } from "./health/probe-scheduler";
import { LocalEventQueue } from "./fallback/queue";
import { EventReplayer } from "./fallback/replayer";
import type { DiagnosticsSnapshot, BreakerDiagnostics } from "./diagnostics";

// ─── Re-exports ─────────────────────────────────────────────────────────────

export { classifyError } from "./classification/error-classifier";
export { LocalEventQueue } from "./fallback/queue";
export { EventReplayer } from "./fallback/replayer";
export { resendAlert } from "./alerts/resend.adapter";
export { telegramAlert } from "./alerts/telegram.adapter";
export { webhookAlert } from "./alerts/webhook.adapter";
export { fetchWithBreaker } from "./fetch";
export {
  executeWithRetry,
  buildRetryContext,
  RetryBudgetExceededError,
} from "./retry";
export {
  CircuitState,
  CircuitOpenError,
  CapacityExceededError,
  BreakerTimeoutError,
  BunbreakerShutdownError,
} from "./types";
export type {
  BreakerConfig,
  BreakerContext,
  BreakerEvent,
  BreakerEventType,
  ClassifiedError,
  CreateBreakerConfig,
  CreateBreakerSQLiteConfig,
  ErrorMapper,
  ProbeConfig,
  ReplayerConfig,
  RetryConfig,
  SQLiteConfig,
  StoreHealth,
} from "./types";
export type { BreakerStats } from "./circuit-breaker";
export type { DiagnosticsSnapshot, BreakerDiagnostics } from "./diagnostics";
export type { FetchWithBreakerOptions } from "./fetch";
export type { AlertOptions } from "./alerts/fetch";
export type { EnqueueOptions } from "./fallback/queue";
export type { RetryAttemptContext, RetryContext } from "./retry";
export type {
  BreakerStore,
  StateReadOptions,
  WindowCounts,
} from "./stores/store.interface";

// ─── Bunbreaker Instance ────────────────────────────────────────────────────

export interface BunbreakerInstance {
  /**
   * Create or retrieve a named circuit breaker.
   */
  for(name: string, config: BreakerConfig): CircuitBreaker;

  /**
   * Typed event emitter — .on("opened", handler), .on("*", handler), etc.
   */
  events: BreakerEventEmitter;

  /**
   * Register a health probe for a named circuit.
   *
   * Probes are NOT auto-registered — you must call this method for each
   * circuit you want to health-check. The probe scheduler runs on the
   * configured `probeSchedule` and only checks circuits that have a
   * registered probe AND are currently in OPEN state.
   */
  probe(name: string, config: ProbeConfig): void;

  /**
   * Get the current store health status.
   */
  health(): StoreHealth;

  /**
   * Get the local event queue for fallback event storage.
   */
  queue: LocalEventQueue;

  /**
   * Create an event replayer for a service.
   */
  replayer(config?: Partial<ReplayerConfig>): EventReplayer;

  /**
   * Get diagnostics snapshot for all registered breakers.
   *
   * Returns state, config, and runtime stats for each breaker,
   * plus aggregate summary counts.
   */
  diagnostics(): Promise<DiagnosticsSnapshot>;

  /**
   * Manual full VACUUM during a maintenance window.
   */
  maintenance(): Promise<void>;

  /**
   * Graceful shutdown — stops Bun.cron probes/purge, closes Redis connections.
   * After shutdown, queue operations will throw.
   */
  shutdown(): Promise<void>;

  /**
   * Support for `await using cb = await createBreaker(...)` syntax.
   * Automatically calls shutdown() when the instance goes out of scope.
   */
  [Symbol.asyncDispose](): Promise<void>;
}

// ─── Default SQLite Config ──────────────────────────────────────────────────

const DEFAULT_SQLITE_CONFIG: Required<SQLiteConfig> = {
  path: "./bunbreaker.db",
  auditRetentionSecs: 2_592_000, // 30 days
  deliveredRetentionSecs: 604_800, // 7 days
  deadRetentionSecs: 2_592_000, // 30 days
  autoPurge: true,
  purgeSchedule: "0 3 * * *", // daily at 03:00 UTC
};

const DEFAULT_REDIS_RECONNECT_INTERVAL_MS = 30_000;
const DEFAULT_REDIS_KEY_PREFIX = "bunbreaker";

// ─── Factory ────────────────────────────────────────────────────────────────

/**
 * Create a bunbreaker instance.
 *
 * ```ts
 * const cb = await createBreaker({
 *   redisUrl: process.env.REDIS_URL,
 *   sqlite: { path: "./bunbreaker.db" },
 *   probeSchedule: "* * * * *",
 * });
 *
 * const result = await cb.for("payment-api", {
 *   failureThreshold: 5,
 *   windowSecs: 60,
 *   resetTimeoutSecs: 30,
 *   timeoutMs: 8000,
 *   retry: { retries: 2, factor: 2, minTimeoutMs: 300, maxTimeoutMs: 1500 },
 * }).execute(() => fetch("https://api.example.com/charge"));
 * ```
 */
export async function createBreaker(
  config: CreateBreakerConfig = {}
): Promise<BunbreakerInstance> {
  const sqliteConfig = {
    ...DEFAULT_SQLITE_CONFIG,
    ...config.sqlite,
  };
  const memoryCacheTtlMs = config.memoryCacheTtlMs ?? 7000;
  const probeSchedule = config.probeSchedule ?? "* * * * *";
  const redisKeyPrefix = validateRedisKeyPrefix(
    config.redisKeyPrefix ?? DEFAULT_REDIS_KEY_PREFIX
  );
  const redisReconnectIntervalMs =
    config.redisReconnectIntervalMs ?? DEFAULT_REDIS_RECONNECT_INTERVAL_MS;
  if (
    !Number.isInteger(redisReconnectIntervalMs) ||
    redisReconnectIntervalMs < 0
  ) {
    throw new Error(
      `[bunbreaker] redisReconnectIntervalMs must be an integer >= 0 (got ${redisReconnectIntervalMs})`
    );
  }
  validateSQLiteConfig(sqliteConfig);

  // ── Initialize stores ───────────────────────────────────────────────
  const memoryStore = new MemoryStore(memoryCacheTtlMs);
  let sqliteStore: SQLiteStore;

  try {
    sqliteStore = new SQLiteStore(sqliteConfig.path);
  } catch (err) {
    if (config.sqlite?.allowInMemoryFallback !== true) {
      throw new Error(
        `[bunbreaker] SQLite initialization failed for "${sqliteConfig.path}". ` +
          `Set sqlite.allowInMemoryFallback=true to continue without persisted queue/audit storage.`,
        { cause: err }
      );
    }

    console.warn(
      `[bunbreaker] SQLite initialization failed for "${sqliteConfig.path}", using in-memory SQLite fallback:`,
      err instanceof Error ? err.message : err
    );
    sqliteStore = new SQLiteStore(":memory:");
  }

  let redisStore: RedisStore | null = null;

  if (config.redisUrl) {
    redisStore = await initRedisStore(
      config.redisUrl,
      memoryStore,
      redisKeyPrefix
    );
  }

  const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);
  let redisReconnectTimer: ReturnType<typeof setInterval> | null = null;
  let redisReconnectInFlight = false;

  if (config.redisUrl && !redisStore && redisReconnectIntervalMs > 0) {
    redisReconnectTimer = setInterval(() => {
      if (redisReconnectInFlight || isShutdown) return;

      redisReconnectInFlight = true;
      void initRedisStore(config.redisUrl!, memoryStore, redisKeyPrefix)
        .then(async (recoveredStore) => {
          if (!recoveredStore) return;
          if (isShutdown) {
            recoveredStore.close();
            return;
          }

          await storeManager.setRedisStore(recoveredStore, breakers.keys());
          if (redisReconnectTimer) {
            clearInterval(redisReconnectTimer);
            redisReconnectTimer = null;
          }
        })
        .finally(() => {
          redisReconnectInFlight = false;
        });
    }, redisReconnectIntervalMs);
    (redisReconnectTimer as { unref?: () => void }).unref?.();
  }

  // ── Initialize components ───────────────────────────────────────────
  const emitter = new BreakerEventEmitter();
  const probeScheduler = new HealthProbeScheduler(storeManager, emitter);
  const queue = new LocalEventQueue(sqliteStore);
  const breakers = new Map<string, CircuitBreaker>();
  const breakerConfigRefs = new Map<string, BreakerConfig>();
  const breakerConfigSignatures = new Map<string, string>();
  const breakerConfigWarningNames = new Set<string>();

  // ── Track shutdown state ────────────────────────────────────────────
  let isShutdown = false;

  const assertNotShutdown = (): void => {
    if (isShutdown) {
      throw new BunbreakerShutdownError();
    }
  };

  // ── Start purge job ─────────────────────────────────────────────────
  let purgeJob: Bun.CronJob | null = null;

  if (sqliteConfig.autoPurge) {
    try {
      purgeJob = Bun.cron(sqliteConfig.purgeSchedule, async () => {
        try {
          if (isShutdown) return; // Guard against running after shutdown

          const now = Math.floor(Date.now() / 1000);
          const auditCutoff = now - sqliteConfig.auditRetentionSecs;
          const deliveredCutoff =
            sqliteConfig.deliveredRetentionSecs > 0
              ? now - sqliteConfig.deliveredRetentionSecs
              : null;
          const deadCutoff =
            sqliteConfig.deadRetentionSecs > 0
              ? now - sqliteConfig.deadRetentionSecs
              : null;

          // Count dead events per service before deletion so we can warn operators
          const deadRows = deadCutoff === null
            ? []
            : sqliteStore.db
                .query<{ service: string; count: number }, [number]>(
                  `SELECT service, COUNT(*) as count FROM event_queue WHERE status = 'dead' AND created_at < ?1 GROUP BY service`
                )
                .all(deadCutoff);

          for (const { service, count } of deadRows) {
            if (count > 0) {
              await emitter.emit({
                type: "queue_purge_warning",
                name: service,
                deadCount: count,
                ts: Date.now(),
              });
            }
          }

          if (deliveredCutoff !== null) {
            sqliteStore.db.run(
              `DELETE FROM event_queue WHERE status = 'delivered' AND created_at < ?1`,
              [deliveredCutoff]
            );
          }
          if (deadCutoff !== null) {
            sqliteStore.db.run(
              `DELETE FROM event_queue WHERE status = 'dead' AND created_at < ?1`,
              [deadCutoff]
            );
            sqliteStore.db.run(
              `DELETE FROM event_queue WHERE status = 'pending' AND created_at < ?1`,
              [deadCutoff]
            );
          }
          if (sqliteConfig.auditRetentionSecs > 0) {
            sqliteStore.purgeAuditEvents(auditCutoff);
          }

          // Compact WAL and reclaim freed pages
          sqliteStore.db.exec("PRAGMA wal_checkpoint(TRUNCATE);");
          sqliteStore.db.exec("PRAGMA incremental_vacuum;");
        } catch (err) {
          console.warn(
            "[bunbreaker] SQLite purge failed:",
            err instanceof Error ? err.message : err
          );
        }
      });
    } catch (err) {
      // Invalid cron expression should not crash the application.
      // Auto-purge will simply not run, but the library still works.
      console.warn(
        `[bunbreaker] Purge scheduler failed to start with schedule "${sqliteConfig.purgeSchedule}":`,
        err instanceof Error ? err.message : err
      );
    }
    (purgeJob as { unref?: () => void } | null)?.unref?.();
  }

  const shutdown = async (): Promise<void> => {
    if (isShutdown) return;
    isShutdown = true;
    if (redisReconnectTimer) {
      clearInterval(redisReconnectTimer);
      redisReconnectTimer = null;
    }
    probeScheduler.stop();
    purgeJob?.stop();
    queue.close();
    storeManager.close();
  };

  // ── Build instance ──────────────────────────────────────────────────
  return {
    for(name: string, breakerConfig: BreakerConfig): CircuitBreaker {
      assertNotShutdown();
      const existing = breakers.get(name);
      if (existing) {
        // Warn once if called with a materially different config.
        // The first config wins — subsequent calls return the existing breaker.
        if (
          breakerConfig !== breakerConfigRefs.get(name) &&
          !breakerConfigWarningNames.has(name) &&
          stableConfigSignature(breakerConfig) !== breakerConfigSignatures.get(name)
        ) {
          breakerConfigWarningNames.add(name);
          console.warn(
            `[bunbreaker] Breaker "${name}" already exists — ignoring new config. ` +
            `Use a different name or reuse the existing reference.`
          );
        }
        return existing;
      }

      const breaker = new CircuitBreaker(
        name,
        breakerConfig,
        storeManager,
        emitter,
        queue,
        assertNotShutdown
      );
      breakers.set(name, breaker);
      breakerConfigRefs.set(name, breakerConfig);
      breakerConfigSignatures.set(name, stableConfigSignature(breakerConfig));
      probeScheduler.registerBreaker(name, breaker);
      return breaker;
    },

    events: emitter,

    probe(name: string, probeConfig: ProbeConfig): void {
      assertNotShutdown();
      probeScheduler.registerProbe(name, probeConfig);
      probeScheduler.start(probeSchedule);
    },

    health(): StoreHealth {
      assertNotShutdown();
      return storeManager.getStoreHealth();
    },

    queue,

    replayer(replayerConfig?: Partial<ReplayerConfig>): EventReplayer {
      assertNotShutdown();
      return new EventReplayer(storeManager, queue, replayerConfig);
    },

    async diagnostics(): Promise<DiagnosticsSnapshot> {
      assertNotShutdown();
      const breakerEntries: BreakerDiagnostics[] = [];
      let openCount = 0;
      let halfOpenCount = 0;
      let closedCount = 0;
      let totalRequests = 0;
      let totalFailures = 0;
      let totalTimeouts = 0;
      let totalRejects = 0;

      for (const [name, breaker] of breakers) {
        const state = await breaker.getState();
        const stats = breaker.getStats();

        if (state === CircuitState.OPEN) openCount++;
        else if (state === CircuitState.HALF_OPEN) halfOpenCount++;
        else closedCount++;

        totalRequests += stats.useCount;
        totalFailures += stats.failureCount;
        totalTimeouts += stats.timeoutCount;
        totalRejects += stats.rejectCount;

        breakerEntries.push({
          name,
          state,
          config: breaker.config,
          stats,
        });
      }

      // Sort by name for stable output
      breakerEntries.sort((a, b) => a.name.localeCompare(b.name));

      return {
        generatedAt: new Date().toISOString(),
        storeHealth: storeManager.getStoreHealth(),
        summary: {
          registeredBreakers: breakers.size,
          openBreakers: openCount,
          halfOpenBreakers: halfOpenCount,
          closedBreakers: closedCount,
          totalRequests,
          totalFailures,
          totalTimeouts,
          totalRejects,
        },
        breakers: breakerEntries,
      };
    },

    async maintenance(): Promise<void> {
      assertNotShutdown();
      sqliteStore.db.exec("VACUUM;");
    },

    async shutdown(): Promise<void> {
      await shutdown();
    },

    async [Symbol.asyncDispose](): Promise<void> {
      await shutdown();
    },
  };
}

async function initRedisStore(
  redisUrl: string,
  memoryStore: MemoryStore,
  redisKeyPrefix: string
): Promise<RedisStore | null> {
  let redisStore: RedisStore | null = null;

  try {
    redisStore = new RedisStore(redisUrl, redisKeyPrefix);
    await redisStore.init(memoryStore);
    return redisStore;
  } catch (err) {
    console.warn(
      "[bunbreaker] Redis initialization failed, continuing without Redis:",
      err instanceof Error ? err.message : err
    );
    redisStore?.close();
    return null;
  }
}

function validateSQLiteConfig(config: Required<SQLiteConfig>): void {
  validateNonNegativeInteger(
    "sqlite.auditRetentionSecs",
    config.auditRetentionSecs
  );
  validateNonNegativeInteger(
    "sqlite.deliveredRetentionSecs",
    config.deliveredRetentionSecs
  );
  validateNonNegativeInteger(
    "sqlite.deadRetentionSecs",
    config.deadRetentionSecs
  );
}

function validateNonNegativeInteger(field: string, value: unknown): void {
  if (!Number.isInteger(value) || (value as number) < 0) {
    throw new Error(
      `[bunbreaker] ${field} must be an integer >= 0 (got ${value})`
    );
  }
}

function validateRedisKeyPrefix(prefix: string): string {
  if (typeof prefix !== "string" || prefix.trim() === "") {
    throw new Error("[bunbreaker] redisKeyPrefix must be a non-empty string");
  }

  const normalized = prefix.trim().replace(/:+$/g, "");
  if (normalized === "") {
    throw new Error("[bunbreaker] redisKeyPrefix must be a non-empty string");
  }

  return normalized;
}

function stableConfigSignature(config: BreakerConfig): string {
  return JSON.stringify(sortForSignature(config));
}

function sortForSignature(value: unknown): unknown {
  if (typeof value === "function") {
    return `[Function:${value.name || "anonymous"}:${value.toString()}]`;
  }

  if (!value || typeof value !== "object") {
    return value;
  }

  if (Array.isArray(value)) {
    return value.map(sortForSignature);
  }

  const sorted: Record<string, unknown> = {};
  for (const key of Object.keys(value).sort()) {
    sorted[key] = sortForSignature((value as Record<string, unknown>)[key]);
  }

  return sorted;
}
