import { describe, expect, test } from "bun:test";
import { elysiaBreaker } from "../src/adapters/elysia";
import { honoBreaker } from "../src/adapters/hono";
import { createBreaker } from "../src/index";
import type { Context, Next } from "hono";

function createHonoContext(path: string): {
  context: Context;
  jsonCalls: unknown[];
} {
  const jsonCalls: unknown[] = [];
  return {
    context: {
      req: {
        path,
        method: "GET",
      },
      set: () => {},
      json: (value: unknown) => {
        jsonCalls.push(value);
        return Response.json(value);
      },
    } as unknown as Context,
    jsonCalls,
  };
}

describe("Framework adapters", () => {
  test("Hono health routes should be opt-in", async () => {
    const cb = await createBreaker({ sqlite: { path: ":memory:" } });
    try {
      let nextCalls = 0;
      const { context, jsonCalls } = createHonoContext("/health/circuits");

      await honoBreaker(cb)(context, (() => {
        nextCalls++;
      }) as Next);

      expect(nextCalls).toBe(1);
      expect(jsonCalls).toHaveLength(0);

      const enabled = createHonoContext("/health/circuits");
      const response = await honoBreaker(cb, { healthRoutes: true })(
        enabled.context,
        (() => {
          throw new Error("next should not run");
        }) as Next
      );

      expect(response).toBeInstanceOf(Response);
      expect(enabled.jsonCalls).toHaveLength(1);
    } finally {
      await cb.shutdown();
    }
  });

  test("Elysia health routes should be opt-in", async () => {
    const cb = await createBreaker({ sqlite: { path: ":memory:" } });
    try {
      const defaultApp = elysiaBreaker(cb);
      const defaultResponse = await defaultApp.handle(
        new Request("http://localhost/health/circuits")
      );
      expect(defaultResponse.status).toBe(404);

      const enabledApp = elysiaBreaker(cb, { healthRoutes: true });
      const enabledResponse = await enabledApp.handle(
        new Request("http://localhost/health/circuits")
      );
      expect(enabledResponse.status).toBe(200);
    } finally {
      await cb.shutdown();
    }
  });
});
