import type { BreakerEvent } from "../types";
import { fetchAlert, type AlertOptions } from "./fetch";

/**
 * Resend email alert adapter.
 *
 * Sends an HTML email via Resend API when a circuit opens.
 * Pure function — no internal state, no coupling to library internals.
 *
 * @param apiKey - Resend API key
 * @param recipients - Array of email addresses to notify
 * @param from - Sender email (default: "bunbreaker@notifications.dev")
 */
export function resendAlert(
  apiKey: string,
  recipients: string[],
  from: string = "bunbreaker@notifications.dev",
  options?: AlertOptions
): (event: BreakerEvent) => Promise<void> {
  return async (event: BreakerEvent) => {
    // Only alert on circuit open events
    if (event.type !== "opened") return;

    const subject = `🔴 Circuit Breaker OPENED: ${event.name}`;
    const circuitName = escapeHtml(event.name);
    const html = `
      <div style="font-family: system-ui, sans-serif; max-width: 600px; margin: 0 auto;">
        <h2 style="color: #dc2626;">⚠️ Circuit Breaker Alert</h2>
        <table style="width: 100%; border-collapse: collapse;">
          <tr>
            <td style="padding: 8px; font-weight: bold; border-bottom: 1px solid #e5e7eb;">Circuit</td>
            <td style="padding: 8px; border-bottom: 1px solid #e5e7eb;">${circuitName}</td>
          </tr>
          <tr>
            <td style="padding: 8px; font-weight: bold; border-bottom: 1px solid #e5e7eb;">State</td>
            <td style="padding: 8px; border-bottom: 1px solid #e5e7eb; color: #dc2626;">OPEN</td>
          </tr>
          <tr>
            <td style="padding: 8px; font-weight: bold; border-bottom: 1px solid #e5e7eb;">Failures</td>
            <td style="padding: 8px; border-bottom: 1px solid #e5e7eb;">${event.failures}</td>
          </tr>
          <tr>
            <td style="padding: 8px; font-weight: bold;">Timestamp</td>
            <td style="padding: 8px;">${new Date(event.ts).toISOString()}</td>
          </tr>
        </table>
        <p style="color: #6b7280; font-size: 12px; margin-top: 16px;">
          Sent by bunbreaker — Bun-native circuit breaker
        </p>
      </div>
    `;

    try {
      const response = await fetchAlert("https://api.resend.com/emails", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${apiKey}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          from,
          to: recipients,
          subject,
          html,
        }),
      }, options);

      if (!response.ok) {
        console.warn(
          `[bunbreaker] Resend alert failed: ${response.status} ${response.statusText}`
        );
      }
    } catch (err) {
      // Alert failures should never crash the application
      console.warn(
        "[bunbreaker] Resend alert error:",
        err instanceof Error ? err.message : err
      );
    }
  };
}

function escapeHtml(value: string): string {
  return value
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}
