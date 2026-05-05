import { Elysia } from "elysia";
import type { CircuitBreaker } from "../circuit-breaker";
import type { BreakerConfig } from "../types";
import type { BunbreakerInstance } from "../index";

/**
 * ElysiaJS adapter for bunbreaker.
 *
 * Injects a `breaker` helper into the Elysia handler context via derive().
 * Also exposes a GET /health/circuits endpoint returning current circuit status.
 *
 * ```ts
 * import { Elysia } from "elysia";
 * import { createBreaker } from "bunbreaker";
 * import { elysiaBreaker } from "bunbreaker/elysia";
 *
 * const cb = await createBreaker({ redisUrl: process.env.REDIS_URL });
 *
 * const app = new Elysia()
 *   .use(elysiaBreaker(cb))
 *   .post("/checkout", async ({ breaker, body }) => {
 *     return await breaker
 *       .for("payment-api", { failureThreshold: 5, windowSecs: 60, resetTimeoutSecs: 30, timeoutMs: 8000 })
 *       .execute(() => paymentService.charge(body));
 *   });
 * ```
 */
export function elysiaBreaker(cb: BunbreakerInstance) {
  return new Elysia({ name: "bunbreaker" })
    .derive(() => ({
      breaker: {
        /**
         * Get or create a named circuit breaker.
         */
        for(name: string, config: BreakerConfig): CircuitBreaker {
          return cb.for(name, config);
        },
      },
    }))
    .get("/health/circuits", () => {
      return cb.health();
    })
    .get("/health/circuits/diagnostics", async () => {
      return cb.diagnostics();
    });
}
