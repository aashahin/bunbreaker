import type { BreakerEvent } from "../types";

/**
 * Telegram bot alert adapter.
 *
 * Sends a Markdown-formatted message to a Telegram chat when a circuit opens.
 * Pure function — no internal state, no coupling to library internals.
 *
 * @param botToken - Telegram Bot API token
 * @param chatId - Telegram chat ID to send alerts to
 */
export function telegramAlert(
  botToken: string,
  chatId: string
): (event: BreakerEvent) => Promise<void> {
  return async (event: BreakerEvent) => {
    // Only alert on circuit open events
    if (event.type !== "opened") return;

    const text = [
      "🔴 *Circuit Breaker OPENED*",
      "",
      `*Circuit:* \`${event.name}\``,
      `*Failures:* ${event.failures}`,
      `*Time:* ${new Date(event.ts).toISOString()}`,
      "",
      "_Sent by bunbreaker_",
    ].join("\n");

    try {
      const response = await fetch(
        `https://api.telegram.org/bot${botToken}/sendMessage`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            chat_id: chatId,
            text,
            parse_mode: "Markdown",
          }),
        }
      );

      if (!response.ok) {
        console.warn(
          `[bunbreaker] Telegram alert failed: ${response.status} ${response.statusText}`
        );
      }
    } catch (err) {
      // Alert failures should never crash the application
      console.warn(
        "[bunbreaker] Telegram alert error:",
        err instanceof Error ? err.message : err
      );
    }
  };
}
