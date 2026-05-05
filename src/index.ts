import type {
  CreateBreakerConfig,
  BreakerConfig,
  StoreHealth,
  SQLiteConfig,
  ProbeConfig,
  ReplayerConfig,
} from "./types";
import { CircuitState } from "./types";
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
export { executeWithRetry, buildRetryContext } from "./retry";
export { CircuitState, CircuitOpenError, BreakerTimeoutError } from "./types";
export type {
  BreakerConfig,
  BreakerContext,
  BreakerEvent,
  BreakerEventType,
  ClassifiedError,
  CreateBreakerConfig,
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
export type { RetryContext } from "./retry";
export type { BreakerStore, WindowCounts } from "./stores/store.interface";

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
  deliveredRetentionSecs: 604_800, // 7 days
  deadRetentionSecs: 2_592_000, // 30 days
  autoPurge: true,
  purgeSchedule: "0 3 * * *", // daily at 03:00 UTC
};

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

  // ── Initialize stores ───────────────────────────────────────────────
  const memoryStore = new MemoryStore(memoryCacheTtlMs);
  const sqliteStore = new SQLiteStore(sqliteConfig.path);

  let redisStore: RedisStore | null = null;

  if (config.redisUrl) {
    try {
      redisStore = new RedisStore(config.redisUrl);
      await redisStore.init(memoryStore);
    } catch (err) {
      // Redis initialization failed — continue without Redis.
      // Unlike a permanent disable, the StoreManager's meta-breaker will
      // attempt Redis operations if a RedisStore instance exists. We set
      // it to null here so StoreManager skips Redis entirely at startup.
      // To retry Redis later, the user must call createBreaker() again.
      console.warn(
        "[bunbreaker] Redis initialization failed, continuing without Redis:",
        err instanceof Error ? err.message : err
      );
      redisStore?.close();
      redisStore = null;
    }
  }

  const storeManager = new StoreManager(redisStore, sqliteStore, memoryStore);

  // ── Initialize components ───────────────────────────────────────────
  const emitter = new BreakerEventEmitter();
  const probeScheduler = new HealthProbeScheduler(storeManager, emitter);
  const queue = new LocalEventQueue(sqliteStore);
  const breakers = new Map<string, CircuitBreaker>();

  // ── Start health probe scheduler ────────────────────────────────────
  probeScheduler.start(probeSchedule);

  // ── Track shutdown state ────────────────────────────────────────────
  let isShutdown = false;

  // ── Start purge job ─────────────────────────────────────────────────
  let purgeJob: Bun.CronJob | null = null;

  if (sqliteConfig.autoPurge) {
    try {
      purgeJob = Bun.cron(sqliteConfig.purgeSchedule, async () => {
        try {
          if (isShutdown) return; // Guard against running after shutdown

          const now = Math.floor(Date.now() / 1000);
          const deliveredCutoff = now - sqliteConfig.deliveredRetentionSecs;
          const deadCutoff = now - sqliteConfig.deadRetentionSecs;

          // Count dead events per service before deletion so we can warn operators
          const deadRows = sqliteStore.db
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

          sqliteStore.db.run(
            `DELETE FROM event_queue WHERE status = 'delivered' AND created_at < ?1`,
            [deliveredCutoff]
          );
          sqliteStore.db.run(
            `DELETE FROM event_queue WHERE status = 'dead' AND created_at < ?1`,
            [deadCutoff]
          );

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
  }

  // ── Build instance ──────────────────────────────────────────────────
  return {
    for(name: string, breakerConfig: BreakerConfig): CircuitBreaker {
      const existing = breakers.get(name);
      if (existing) {
        // Warn if called with a different config reference for the same name.
        // The first config wins — subsequent calls return the existing breaker.
        if (breakerConfig !== existing.config) {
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
        queue
      );
      breakers.set(name, breaker);
      probeScheduler.registerBreaker(name, breaker);
      return breaker;
    },

    events: emitter,

    probe(name: string, probeConfig: ProbeConfig): void {
      probeScheduler.registerProbe(name, probeConfig);
    },

    health(): StoreHealth {
      return storeManager.getStoreHealth();
    },

    queue,

    replayer(replayerConfig?: Partial<ReplayerConfig>): EventReplayer {
      return new EventReplayer(storeManager, queue, replayerConfig);
    },

    async diagnostics(): Promise<DiagnosticsSnapshot> {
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
      sqliteStore.db.exec("VACUUM;");
    },

    async shutdown(): Promise<void> {
      isShutdown = true;
      probeScheduler.stop();
      purgeJob?.stop();
      storeManager.close();
    },

    async [Symbol.asyncDispose](): Promise<void> {
      isShutdown = true;
      probeScheduler.stop();
      purgeJob?.stop();
      storeManager.close();
    },
  };
}
