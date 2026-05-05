import type { BreakerEvent, BreakerEventType } from "../types";

type EventHandler = (event: BreakerEvent) => Promise<void> | void;

/**
 * Typed event emitter for circuit breaker state transitions.
 *
 * Supports:
 * - Named event listeners: .on("opened", handler)
 * - Wildcard listener: .on("*", handler) — receives all events
 * - Multiple handlers per event type
 * - All handlers run concurrently via Promise.allSettled
 * - Chainable .on() API
 */
export class BreakerEventEmitter {
  private handlers = new Map<string, EventHandler[]>();

  /**
   * Register an event handler for a specific event type or wildcard "*".
   * Returns `this` for chaining.
   */
  on(type: BreakerEventType | "*", handler: EventHandler): this {
    const existing = this.handlers.get(type) ?? [];
    existing.push(handler);
    this.handlers.set(type, existing);
    return this;
  }

  /**
   * Remove an event handler.
   */
  off(type: BreakerEventType | "*", handler: EventHandler): this {
    const existing = this.handlers.get(type);
    if (existing) {
      const idx = existing.indexOf(handler);
      if (idx !== -1) {
        existing.splice(idx, 1);
      }
    }
    return this;
  }

  /**
   * Register a one-time event handler. Automatically removed after first invocation.
   * Returns `this` for chaining.
   */
  once(type: BreakerEventType | "*", handler: EventHandler): this {
    const wrapper: EventHandler = (event) => {
      this.off(type, wrapper);
      return handler(event);
    };
    return this.on(type, wrapper);
  }

  /**
   * Remove all registered handlers (useful for shutdown and testing).
   */
  clear(): void {
    this.handlers.clear();
  }

  /**
   * Emit an event to all registered handlers.
   *
   * Named handlers + wildcard handlers all run concurrently.
   * One failing handler never blocks others or the main execution path.
   */
  async emit(event: BreakerEvent): Promise<void> {
    const namedHandlers = this.handlers.get(event.type) ?? [];
    const wildcardHandlers = this.handlers.get("*") ?? [];
    const allHandlers = [...namedHandlers, ...wildcardHandlers];

    if (allHandlers.length === 0) return;

    // Run all handlers concurrently — failures are swallowed
    await Promise.allSettled(
      allHandlers.map((handler) => {
        try {
          return Promise.resolve(handler(event));
        } catch {
          return Promise.resolve();
        }
      })
    );
  }
}
