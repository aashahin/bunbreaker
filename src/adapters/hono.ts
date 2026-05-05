import type { Context, Next } from "hono";
import type { CircuitBreaker } from "../circuit-breaker";
import type { BreakerConfig } from "../types";
import type { BunbreakerInstance } from "../index";

// Extend Hono's Variables type
declare module "hono" {
  interface ContextVariableMap {
    breaker: {
      for(name: string, config: BreakerConfig): CircuitBreaker;
    };
  }
}

/**
 * Hono middleware adapter for bunbreaker.
 *
 * Injects a `breaker` helper into `c.var` for use in route handlers.
 *
 * ```ts
 * import { Hono } from "hono";
 * import { createBreaker } from "bunbreaker";
 * import { honoBreaker } from "bunbreaker/hono";
 *
 * const cb = await createBreaker({ redisUrl: process.env.REDIS_URL });
 * const app = new Hono();
 *
 * app.use("*", honoBreaker(cb));
 *
 * app.get("/resource", async (c) => {
 *   const result = await c.var.breaker
 *     .for("upstream", { failureThreshold: 5, windowSecs: 60, resetTimeoutSecs: 30, timeoutMs: 5000 })
 *     .execute(() => fetchUpstream());
 *   return c.json(result);
 * });
 * ```
 */
export function honoBreaker(cb: BunbreakerInstance) {
  return async (c: Context, next: Next) => {
    c.set("breaker", {
      for(name: string, config: BreakerConfig): CircuitBreaker {
        return cb.for(name, config);
      },
    });

    // Health endpoint
    if (c.req.path === "/health/circuits" && c.req.method === "GET") {
      return c.json(cb.health());
    }

    // Diagnostics endpoint
    if (c.req.path === "/health/circuits/diagnostics" && c.req.method === "GET") {
      return c.json(await cb.diagnostics());
    }

    await next();
  };
}
