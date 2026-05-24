import { CircuitState, type ProbeConfig } from "../types";
import type { StoreManager } from "../stores/store-manager";
import type { BreakerEventEmitter } from "../events/emitter";
import type { CircuitBreaker } from "../circuit-breaker";

/**
 * Health probe scheduler using Bun.cron in-process mode.
 *
 * Uses Bun.cron(expression, callback) — the in-process mode introduced in Bun v1.3.12.
 * All schedules run in UTC. No-overlap guarantee: the next invocation is scheduled
 * only after the handler's returned Promise settles.
 *
 * Only circuits currently in OPEN state are probed.
 * A successful probe triggers transition to HALF_OPEN.
 */
export class HealthProbeScheduler {
  private readonly store: StoreManager;
  private readonly emitter: BreakerEventEmitter;
  private readonly probes = new Map<string, ProbeConfig>();
  private readonly breakers = new Map<string, CircuitBreaker>();
  private cronJob: Bun.CronJob | null = null;

  constructor(store: StoreManager, emitter: BreakerEventEmitter) {
    this.store = store;
    this.emitter = emitter;
  }

  /**
   * Register a health probe for a named circuit.
   */
  registerProbe(name: string, config: ProbeConfig): void {
    this.probes.set(name, config);
    this.store.setProbeGate(name, config.gateHalfOpen !== false);
  }

  /**
   * Register a circuit breaker instance for state checking.
   */
  registerBreaker(name: string, breaker: CircuitBreaker): void {
    this.breakers.set(name, breaker);
  }

  /**
   * Start the cron-based health probe scheduler.
   *
   * @param schedule - Cron expression (default: "* * * * *" — every minute, UTC)
   */
  start(schedule: string = "* * * * *"): void {
    if (this.cronJob) return; // Already running

    // Bun.cron(expression, callback) — expression first, callback second.
    // Returns a CronJob handle with .stop(), .ref(), .unref(), and [Symbol.dispose]()
    try {
      this.cronJob = Bun.cron(schedule, async () => {
        await this.runProbes();
      });
      (this.cronJob as { unref?: () => void }).unref?.();
    } catch (err) {
      // Invalid cron expression should not crash the entire application.
      // Health probes will simply not run, but circuit breaking still works.
      console.warn(
        `[bunbreaker] Health probe scheduler failed to start with schedule "${schedule}":`,
        err instanceof Error ? err.message : err
      );
    }
  }

  /**
   * Run all registered health probes.
   * Only probes circuits currently in OPEN state.
   */
  private async runProbes(): Promise<void> {
    const probePromises = Array.from(this.probes.entries()).map(
      async ([name, probeConfig]) => {
        const state = await this.store.getState(name, {
          allowAutoHalfOpen: false,
        });

        if (state !== CircuitState.OPEN) {
          return; // Only probe OPEN circuits
        }

        const healthy = await this.checkHealth(probeConfig);

        if (healthy) {
          // Transition to HALF_OPEN — the next real request becomes the trial
          const transitioned = await this.store.setState(
            name,
            CircuitState.HALF_OPEN,
            undefined,
            CircuitState.OPEN
          );
          if (!transitioned) return;

          // Log the probe-triggered transition
          try {
            const sqliteStore = this.store.getSQLiteStore();
            sqliteStore.logEvent(
              name,
              "HALF_OPEN",
              "Health probe succeeded",
              this.store.getStoreHealth().currentLayer
            );
          } catch {
            // Audit failures should not turn a successful probe into a failure.
          }

          await this.emitter.emit({
            type: "half_open",
            name,
            ts: Date.now(),
          });
        }
      }
    );

    // Run all probes in parallel — individual failures are isolated
    await Promise.allSettled(probePromises);
  }

  /**
   * Check if a service is healthy by making a GET request.
   */
  private async checkHealth(config: ProbeConfig): Promise<boolean> {
    const expectedStatus = config.expectedStatus ?? 200;
    const timeoutMs = config.timeoutMs ?? 3000;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);

    try {
      const response = await fetch(config.url, {
        method: "GET",
        signal: controller.signal,
      });

      return response.status === expectedStatus;
    } catch {
      return false;
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Stop the health probe scheduler.
   */
  stop(): void {
    if (this.cronJob) {
      this.cronJob.stop();
      this.cronJob = null;
    }
  }
}
