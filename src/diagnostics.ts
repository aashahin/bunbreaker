import type { CircuitState, BreakerConfig, StoreHealth } from "./types";
import type { BreakerStats } from "./circuit-breaker";

// ─── Diagnostics Types ─────────────────────────────────────────────────────

/**
 * Diagnostics snapshot for a single breaker.
 */
export interface BreakerDiagnostics {
  /** Breaker name. */
  name: string;
  /** Current circuit state. */
  state: CircuitState;
  /** Breaker configuration. */
  config: BreakerConfig;
  /** Runtime statistics. */
  stats: BreakerStats;
}

/**
 * Full diagnostics snapshot across all registered breakers.
 */
export interface DiagnosticsSnapshot {
  /** ISO timestamp when the snapshot was generated. */
  generatedAt: string;
  /** Current store health status. */
  storeHealth: StoreHealth;
  /** Aggregate summary. */
  summary: {
    registeredBreakers: number;
    openBreakers: number;
    halfOpenBreakers: number;
    closedBreakers: number;
    totalRequests: number;
    totalFailures: number;
    totalTimeouts: number;
    totalRejects: number;
  };
  /** Per-breaker diagnostics. */
  breakers: BreakerDiagnostics[];
}
