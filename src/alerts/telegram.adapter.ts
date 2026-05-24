import type { BreakerEvent } from "../types";
import { fetchAlert, type AlertOptions } from "./fetch";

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
  chatId: string,
  options?: AlertOptions
): (event: BreakerEvent) => Promise<void> {
  return async (event: BreakerEvent) => {
    // Only alert on circuit open events
    if (event.type !== "opened") return;

    const circuitName = escapeMarkdownV2(event.name);
    const time = escapeMarkdownV2(new Date(event.ts).toISOString());
    const text = [
      "🔴 *Circuit Breaker OPENED*",
      "",
      `*Circuit:* ${circuitName}`,
      `*Failures:* ${event.failures}`,
      `*Time:* ${time}`,
      "",
      "_Sent by bunbreaker_",
    ].join("\n");

    try {
      const response = await fetchAlert(
        `https://api.telegram.org/bot${botToken}/sendMessage`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            chat_id: chatId,
            text,
            parse_mode: "MarkdownV2",
          }),
        },
        options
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

function escapeMarkdownV2(value: string): string {
  return value.replace(/([\\_*\[\]()~`>#+\-=|{}.!])/g, "\\$1");
}
