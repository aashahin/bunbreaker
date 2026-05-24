import { Elysia } from "elysia";
import type { CircuitBreaker } from "../circuit-breaker";
import type { BreakerConfig } from "../types";
import type { BunbreakerInstance } from "../index";

export interface ElysiaBreakerHealthRoutesOptions {
  healthPath?: string;
  diagnosticsPath?: string;
  diagnostics?: boolean;
}

export interface ElysiaBreakerOptions {
  healthRoutes?: boolean | ElysiaBreakerHealthRoutesOptions;
}

/**
 * ElysiaJS adapter for bunbreaker.
 *
 * Injects a `breaker` helper into the Elysia handler context via derive().
 * Optional health/diagnostics routes can be enabled with `healthRoutes`.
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
export function elysiaBreaker(
  cb: BunbreakerInstance,
  options: ElysiaBreakerOptions = {}
) {
  const healthRoutes = normalizeHealthRoutes(options.healthRoutes);
  let app = new Elysia({ name: "bunbreaker" })
    .derive(() => ({
      breaker: {
        /**
         * Get or create a named circuit breaker.
         */
        for(name: string, config: BreakerConfig): CircuitBreaker {
          return cb.for(name, config);
        },
      },
    }));

  if (healthRoutes) {
    app = app.get(healthRoutes.healthPath, () => {
      return cb.health();
    });

    if (healthRoutes.diagnostics) {
      app = app.get(healthRoutes.diagnosticsPath, async () => {
        return cb.diagnostics();
      });
    }
  }

  return app;
}

function normalizeHealthRoutes(
  healthRoutes: ElysiaBreakerOptions["healthRoutes"]
): Required<ElysiaBreakerHealthRoutesOptions> | null {
  if (!healthRoutes) return null;
  if (healthRoutes === true) {
    return {
      healthPath: "/health/circuits",
      diagnosticsPath: "/health/circuits/diagnostics",
      diagnostics: true,
    };
  }

  return {
    healthPath: healthRoutes.healthPath ?? "/health/circuits",
    diagnosticsPath:
      healthRoutes.diagnosticsPath ?? "/health/circuits/diagnostics",
    diagnostics: healthRoutes.diagnostics ?? true,
  };
}
