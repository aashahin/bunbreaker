import { afterEach, describe, expect, test } from "bun:test";
import { resendAlert } from "../src/alerts/resend.adapter";
import { telegramAlert } from "../src/alerts/telegram.adapter";
import { webhookAlert } from "../src/alerts/webhook.adapter";

const originalFetch = globalThis.fetch;
const originalWarn = console.warn;

function installFetchMock(
  fn: (
    input: Parameters<typeof fetch>[0],
    init?: Parameters<typeof fetch>[1]
  ) => Promise<Response>
): void {
  globalThis.fetch = Object.assign(fn, {
    preconnect: originalFetch.preconnect,
  }) as typeof fetch;
}

afterEach(() => {
  globalThis.fetch = originalFetch;
  console.warn = originalWarn;
});

describe("Alert adapters", () => {
  test("resendAlert should escape circuit names in HTML body", async () => {
    const requestBodies: Array<{ html?: string }> = [];
    installFetchMock(async (_input, init) => {
      requestBodies.push(JSON.parse(String(init?.body)));
      return new Response("ok", { status: 200 });
    });

    await resendAlert("api-key", ["ops@example.test"])({
      type: "opened",
      name: `<script>alert("x")</script>&'`,
      failures: 2,
      ts: 1_700_000_000_000,
    });

    expect(String(requestBodies[0]?.html)).toContain(
      "&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;&amp;&#39;"
    );
    expect(String(requestBodies[0]?.html)).not.toContain("<script>");
  });

  test("telegramAlert should escape circuit names for MarkdownV2", async () => {
    const requestBodies: Array<{ parse_mode?: string; text?: string }> = [];
    installFetchMock(async (_input, init) => {
      requestBodies.push(JSON.parse(String(init?.body)));
      return new Response("ok", { status: 200 });
    });

    await telegramAlert("token", "chat")({
      type: "opened",
      name: "pay_api[v2]`prod`!",
      failures: 3,
      ts: 1_700_000_000_000,
    });

    expect(requestBodies[0]?.parse_mode).toBe("MarkdownV2");
    expect(String(requestBodies[0]?.text)).toContain("pay\\_api\\[v2\\]\\`prod\\`\\!");
  });

  test("webhookAlert should abort slow alert requests", async () => {
    let aborted = false;
    console.warn = () => {};
    installFetchMock(async (_input, init) => {
      return new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => {
          aborted = true;
          reject(new DOMException("aborted", "AbortError"));
        });
      });
    });

    await webhookAlert(
      "https://example.test/webhook",
      undefined,
      { timeoutMs: 20 }
    )({
      type: "opened",
      name: "payments",
      failures: 1,
      ts: Date.now(),
    });

    expect(aborted).toBe(true);
  });
});
