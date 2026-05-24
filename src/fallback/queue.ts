import type { SQLiteStore } from "../stores/sqlite.store";

export interface EnqueueOptions {
  /**
   * Maximum pending rows allowed for a service. 0 disables this check.
   */
  maxPending?: number;
  /**
   * Maximum serialized payload size in bytes. 0 disables this check.
   */
  maxPayloadBytes?: number;
  /**
   * Pending rows older than this are deleted before enqueue. 0 disables expiry.
   */
  pendingTtlSecs?: number;
}

const DEFAULT_MAX_PENDING = 10_000;
const DEFAULT_MAX_PAYLOAD_BYTES = 256 * 1024;
const DEFAULT_PENDING_TTL_SECS = 604_800;

/**
 * SQLite-backed outbox queue for events that could not be delivered
 * because the circuit was OPEN.
 *
 * When a service recovers, stored events are replayed in order.
 * Retry strategy: exponential backoff with cap.
 *
 *   attempt 1 → retry after 10s
 *   attempt 2 → retry after 20s
 *   attempt 3 → retry after 40s
 *   attempt 4 → retry after 80s
 *   attempt 5 → status = 'dead'
 *
 * Max backoff is capped at 1 hour (3600s).
 */
export class LocalEventQueue {
  private readonly db: SQLiteStore["db"];
  private closed = false;

  constructor(sqliteStore: SQLiteStore) {
    this.db = sqliteStore.db;
  }

  /**
   * Enqueue an event for later replay.
   */
  enqueue(service: string, payload: unknown, options: EnqueueOptions = {}): void {
    this.assertOpen();

    const maxPending = options.maxPending ?? DEFAULT_MAX_PENDING;
    const maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;
    const pendingTtlSecs = options.pendingTtlSecs ?? DEFAULT_PENDING_TTL_SECS;
    const serialized = JSON.stringify(payload);
    if (serialized === undefined) {
      throw new Error("fallback queue payload is not JSON-serializable");
    }

    if (pendingTtlSecs > 0) {
      this.purgeExpiredPending(service, pendingTtlSecs);
    }

    if (maxPayloadBytes > 0) {
      const size = new TextEncoder().encode(serialized).byteLength;
      if (size > maxPayloadBytes) {
        throw new Error(
          `fallback queue payload too large (${size} bytes > ${maxPayloadBytes} bytes)`
        );
      }
    }

    if (maxPending > 0 && this.pendingCount(service) >= maxPending) {
      throw new Error(
        `fallback queue pending limit reached for "${service}" (${maxPending})`
      );
    }

    this.db.run(
      `INSERT INTO event_queue (service, payload) VALUES (?1, ?2)`,
      [service, serialized]
    );
  }

  /**
   * Fetch pending events for a service, ordered by id ASC (FIFO).
   */
  fetchPending(
    service: string,
    limit: number = 50
  ): Array<{ id: number; payload: string; attempts: number }> {
    this.assertOpen();

    const now = Math.floor(Date.now() / 1000);

    return this.db
      .query<
        { id: number; payload: string; attempts: number },
        [string, number, number]
      >(
        `SELECT id, payload, attempts FROM event_queue
         WHERE service = ?1 AND status = 'pending' AND next_retry <= ?2
         ORDER BY id ASC LIMIT ?3`
      )
      .all(service, now, limit);
  }

  /**
   * Mark an event as successfully delivered.
   */
  markDelivered(id: number): void {
    this.assertOpen();

    this.db.run(
      `UPDATE event_queue SET status = 'delivered' WHERE id = ?1`,
      [id]
    );
  }

  /**
   * Mark an event as failed, incrementing attempts and scheduling retry.
   * After MAX_ATTEMPTS (5), the event is marked as 'dead'.
   *
   * @param id - Event row ID
   * @param newAttemptCount - The new total attempt count (post-increment).
   *   Caller should pass `event.attempts + 1`.
   */
  markFailed(id: number, newAttemptCount: number): void {
    this.assertOpen();

    const MAX_ATTEMPTS = 5;
    const MAX_BACKOFF_SECS = 3600; // 1 hour

    if (newAttemptCount >= MAX_ATTEMPTS) {
      this.db.run(
        `UPDATE event_queue SET status = 'dead', attempts = ?2 WHERE id = ?1`,
        [id, newAttemptCount]
      );
      return;
    }

    // Exponential backoff: 10 * 2^(attempt-1), capped at 1 hour
    const backoffSecs = Math.min(10 * Math.pow(2, newAttemptCount - 1), MAX_BACKOFF_SECS);
    const nextRetry = Math.floor(Date.now() / 1000) + backoffSecs;

    this.db.run(
      `UPDATE event_queue SET attempts = ?2, next_retry = ?3 WHERE id = ?1`,
      [id, newAttemptCount, nextRetry]
    );
  }

  /**
   * Get the count of pending events for a service (regardless of retry schedule).
   * NOTE: This may be higher than fetchableCount() because it includes events
   * whose next_retry is still in the future.
   */
  pendingCount(service: string): number {
    this.assertOpen();

    const row = this.db
      .query<{ count: number }, [string]>(
        `SELECT COUNT(*) as count FROM event_queue WHERE service = ?1 AND status = 'pending'`
      )
      .get(service);

    return row?.count ?? 0;
  }

  /**
   * Get the count of pending events that are currently fetchable (next_retry <= now).
   * This matches the filter used by fetchPending().
   */
  fetchableCount(service: string): number {
    this.assertOpen();

    const now = Math.floor(Date.now() / 1000);
    const row = this.db
      .query<{ count: number }, [string, number]>(
        `SELECT COUNT(*) as count FROM event_queue WHERE service = ?1 AND status = 'pending' AND next_retry <= ?2`
      )
      .get(service, now);

    return row?.count ?? 0;
  }

  /**
   * Get the count of dead events for a service.
   */
  deadCount(service: string): number {
    this.assertOpen();

    const row = this.db
      .query<{ count: number }, [string]>(
        `SELECT COUNT(*) as count FROM event_queue WHERE service = ?1 AND status = 'dead'`
      )
      .get(service);

    return row?.count ?? 0;
  }

  purgeExpiredPending(service: string, pendingTtlSecs: number): number {
    this.assertOpen();

    if (pendingTtlSecs <= 0) return 0;

    const cutoff = Math.floor(Date.now() / 1000) - pendingTtlSecs;
    const result = this.db.run(
      `DELETE FROM event_queue
       WHERE service = ?1 AND status = 'pending' AND created_at < ?2`,
      [service, cutoff]
    );

    return result.changes;
  }

  close(): void {
    this.closed = true;
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new Error("bunbreaker queue has been shut down");
    }
  }
}
