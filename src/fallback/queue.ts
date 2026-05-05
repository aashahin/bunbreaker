import type { SQLiteStore } from "../stores/sqlite.store";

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

  constructor(sqliteStore: SQLiteStore) {
    this.db = sqliteStore.db;
  }

  /**
   * Enqueue an event for later replay.
   */
  enqueue(service: string, payload: unknown): void {
    this.db.run(
      `INSERT INTO event_queue (service, payload) VALUES (?1, ?2)`,
      [service, JSON.stringify(payload)]
    );
  }

  /**
   * Fetch pending events for a service, ordered by id ASC (FIFO).
   */
  fetchPending(
    service: string,
    limit: number = 50
  ): Array<{ id: number; payload: string; attempts: number }> {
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
    const row = this.db
      .query<{ count: number }, [string]>(
        `SELECT COUNT(*) as count FROM event_queue WHERE service = ?1 AND status = 'dead'`
      )
      .get(service);

    return row?.count ?? 0;
  }
}
