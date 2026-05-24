export interface AlertOptions {
  timeoutMs?: number;
}

export const DEFAULT_ALERT_TIMEOUT_MS = 5000;

export async function fetchAlert(
  input: string | URL | Request,
  init: RequestInit,
  options?: AlertOptions
): Promise<Response> {
  const timeoutMs = options?.timeoutMs ?? DEFAULT_ALERT_TIMEOUT_MS;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);

  try {
    return await fetch(input, {
      ...init,
      signal: controller.signal,
    });
  } finally {
    clearTimeout(timer);
  }
}
