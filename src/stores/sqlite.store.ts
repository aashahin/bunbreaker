import { Database } from "bun:sqlite";
import { CircuitState } from "../types";
import type { BreakerStore, WindowCounts } from "./store.interface";

/**
 * SQLite-backed store serving two roles:
 * 1. Fallback store when Redis is unavailable
 * 2. Permanent audit log for all state transitions
 *
 * WAL mode is enabled for concurrent read/write access.
 * All reads use bun:sqlite's synchronous API for performance.
 */
export class SQLiteStore implements BreakerStore {
  public readonly db: Database;

  constructor(path: string) {
    this.db = new Database(path, { create: true });

    // Enable WAL before any other operation.
    // WAL allows concurrent readers during writes — critical when Redis is down
    // and both audit writes and fallback reads happen simultaneously.
    this.db.exec("PRAGMA journal_mode = WAL;");

    // NORMAL is safe with WAL: worst case on crash is losing the last transaction,
    // which is acceptable since Redis holds authoritative state when available.
    this.db.exec("PRAGMA synchronous = NORMAL;");

    // Wait up to 5s on contention instead of immediately throwing SQLITE_BUSY.
    this.db.exec("PRAGMA busy_timeout = 5000;");

    // 8 MB page cache — reduces disk I/O during high-volume fallback periods.
    this.db.exec("PRAGMA cache_size = -8000;");

    // Temp tables stay in memory — avoids disk temp files during query planning.
    this.db.exec("PRAGMA temp_store = MEMORY;");

    this.createTables();
  }

  private createTables(): void {
    this.db.exec(`
      -- Active state (used as fallback)
      CREATE TABLE IF NOT EXISTS breaker_state (
        name         TEXT PRIMARY KEY,
        state        TEXT NOT NULL,
        failures     INTEGER DEFAULT 0,
        successes    INTEGER DEFAULT 0,
        updated      INTEGER DEFAULT (unixepoch()),
        succ_updated INTEGER DEFAULT (unixepoch()),
        reset_at     INTEGER  -- Unix timestamp when OPEN should transition to HALF_OPEN (null if not OPEN)
      );

      -- Permanent event history (never deleted by normal operations)
      CREATE TABLE IF NOT EXISTS breaker_events (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        name      TEXT NOT NULL,
        event     TEXT NOT NULL,
        reason    TEXT,
        layer     TEXT,
        ts        INTEGER DEFAULT (unixepoch())
      );

      -- Outbox queue for fallback mode
      CREATE TABLE IF NOT EXISTS event_queue (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        service    TEXT NOT NULL,
        payload    TEXT NOT NULL,
        attempts   INTEGER DEFAULT 0,
        status     TEXT DEFAULT 'pending',
        created_at INTEGER DEFAULT (unixepoch()),
        next_retry INTEGER DEFAULT (unixepoch())
      );

      -- Distributed lock table (used when Redis is unavailable)
      CREATE TABLE IF NOT EXISTS replay_lock (
        service   TEXT PRIMARY KEY,
        instance  TEXT NOT NULL,
        acquired  INTEGER DEFAULT (unixepoch()),
        expires   INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_service_status ON event_queue (service, status, next_retry);
    `);

    // Migration: add successes column to existing databases
    try {
      this.db.exec(`ALTER TABLE breaker_state ADD COLUMN successes INTEGER DEFAULT 0`);
    } catch {
      // Column already exists — ignore
    }

    // Migration: add succ_updated column to existing databases
    try {
      this.db.exec(`ALTER TABLE breaker_state ADD COLUMN succ_updated INTEGER DEFAULT (unixepoch())`);
    } catch {
      // Column already exists — ignore
    }
  }

  async getState(name: string): Promise<CircuitState> {
    const row = this.db
      .query<{ state: string; reset_at: number | null }, [string]>(
        "SELECT state, reset_at FROM breaker_state WHERE name = ?1"
      )
      .get(name);

    if (!row) return CircuitState.CLOSED;

    // Validate the state string
    if (!isValidCircuitState(row.state)) return CircuitState.CLOSED;

    // Auto-transition: if OPEN and reset_at has passed, treat as HALF_OPEN
    if (
      row.state === CircuitState.OPEN &&
      row.reset_at !== null &&
      Math.floor(Date.now() / 1000) >= row.reset_at
    ) {
      // Update the stored state to HALF_OPEN
      this.db.run(
        "UPDATE breaker_state SET state = ?2, reset_at = NULL, updated = unixepoch() WHERE name = ?1",
        [name, CircuitState.HALF_OPEN]
      );
      return CircuitState.HALF_OPEN;
    }

    return row.state as CircuitState;
  }

  async setState(
    name: string,
    state: CircuitState,
    ttl?: number
  ): Promise<boolean> {
    const resetAt =
      state === CircuitState.OPEN && ttl && ttl > 0
        ? Math.floor(Date.now() / 1000) + ttl
        : null;

    this.db.run(
      `INSERT INTO breaker_state (name, state, updated, reset_at)
       VALUES (?1, ?2, unixepoch(), ?3)
       ON CONFLICT(name) DO UPDATE SET state = ?2, updated = unixepoch(), reset_at = ?3`,
      [name, state, resetAt]
    );
    return true;
  }

  async incrementFailure(name: string, windowSecs: number): Promise<number> {
    const now = Math.floor(Date.now() / 1000);

    // Atomic upsert with proper tumbling window semantics:
    // - If no row exists: insert with failures=1, window_start=now
    // - If window expired (now - window_start > windowSecs): reset to 1, new window_start
    // - If window active: increment failures, keep original window_start
    //
    // The `updated` column tracks the window start time for failure counting.
    // It is only reset when the window expires, NOT on every increment.
    // This prevents the sliding-anchor bug where failures spread over a long
    // period could trigger OPEN as long as each was within windowSecs of the previous.
    this.db.run(
      `INSERT INTO breaker_state (name, state, failures, updated)
       VALUES (?1, 'CLOSED', 1, ?2)
       ON CONFLICT(name) DO UPDATE SET
         failures = CASE
           WHEN (?2 - breaker_state.updated) > ?3 THEN 1
           ELSE breaker_state.failures + 1
         END,
         updated = CASE
           WHEN (?2 - breaker_state.updated) > ?3 THEN ?2
           ELSE breaker_state.updated
         END`,
      [name, now, windowSecs]
    );

    const row = this.db
      .query<{ failures: number }, [string]>(
        "SELECT failures FROM breaker_state WHERE name = ?1"
      )
      .get(name);

    return row?.failures ?? 1;
  }

  async resetFailures(name: string): Promise<void> {
    this.db.run(
      "UPDATE breaker_state SET failures = 0, successes = 0, updated = unixepoch(), succ_updated = unixepoch() WHERE name = ?1",
      [name]
    );
  }

  async incrementSuccess(name: string, windowSecs: number): Promise<void> {
    const now = Math.floor(Date.now() / 1000);

    // Use succ_updated as the window anchor for successes (independent from failures)
    this.db.run(
      `INSERT INTO breaker_state (name, state, successes, succ_updated)
       VALUES (?1, 'CLOSED', 1, ?2)
       ON CONFLICT(name) DO UPDATE SET
         successes = CASE
           WHEN (?2 - breaker_state.succ_updated) > ?3 THEN 1
           ELSE breaker_state.successes + 1
         END,
         succ_updated = CASE
           WHEN (?2 - breaker_state.succ_updated) > ?3 THEN ?2
           ELSE breaker_state.succ_updated
         END`,
      [name, now, windowSecs]
    );
  }

  async getWindowCounts(name: string, windowSecs: number): Promise<WindowCounts> {
    const now = Math.floor(Date.now() / 1000);

    const row = this.db
      .query<{ failures: number; successes: number; updated: number; succ_updated: number }, [string]>(
        "SELECT failures, successes, updated, succ_updated FROM breaker_state WHERE name = ?1"
      )
      .get(name);

    if (!row) return { failures: 0, successes: 0 };

    // Check each window independently
    const failures = (now - row.updated > windowSecs) ? 0 : row.failures;
    const successes = (now - row.succ_updated > windowSecs) ? 0 : row.successes;

    return { failures, successes };
  }

  /**
   * Record an audit event (permanent, never deleted by normal operations).
   */
  logEvent(
    name: string,
    event: string,
    reason?: string,
    layer?: string
  ): void {
    this.db.run(
      `INSERT INTO breaker_events (name, event, reason, layer)
       VALUES (?1, ?2, ?3, ?4)`,
      [name, event, reason ?? null, layer ?? null]
    );
  }

  /**
   * Close the database connection.
   */
  close(): void {
    this.db.close();
  }
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

const VALID_STATES = new Set(Object.values(CircuitState));

function isValidCircuitState(value: string): value is CircuitState {
  return VALID_STATES.has(value as CircuitState);
}
