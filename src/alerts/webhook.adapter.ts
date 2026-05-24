import type { BreakerEvent } from "../types";
import { fetchAlert, type AlertOptions } from "./fetch";

/**
 * Generic webhook alert adapter.
 *
 * POSTs the raw event JSON to any HTTP endpoint.
 * Pure function — no internal state, no coupling to library internals.
 *
 * @param url - Webhook URL to POST events to
 * @param headers - Optional additional headers
 */
export function webhookAlert(
  url: string,
  headers?: Record<string, string>,
  options?: AlertOptions
): (event: BreakerEvent) => Promise<void> {
  return async (event: BreakerEvent) => {
    // Only alert on circuit open events by default
    if (event.type !== "opened") return;

    try {
      const response = await fetchAlert(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          ...headers,
        },
        body: JSON.stringify(event),
      }, options);

      if (!response.ok) {
        console.warn(
          `[bunbreaker] Webhook alert failed: ${response.status} ${response.statusText}`
        );
      }
    } catch (err) {
      // Alert failures should never crash the application
      console.warn(
        "[bunbreaker] Webhook alert error:",
        err instanceof Error ? err.message : err
      );
    }
  };
}
