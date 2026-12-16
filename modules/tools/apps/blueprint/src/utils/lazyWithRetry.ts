import { type ComponentType, lazy } from "react";

export type ImportRetryOptions = {
  retries?: number;
  baseDelayMs?: number;
};

/**
 * Retries a dynamic `import()` a bounded number of times with exponential backoff, forcing a
 * fresh network request on each attempt. Exported separately from `lazyWithRetry` so the
 * retry contract itself is unit-testable without needing React to render/suspend.
 */
export async function importWithRetry<T>(
  importFn: () => Promise<T>,
  { retries = 3, baseDelayMs = 500 }: ImportRetryOptions = {}
): Promise<T> {
  let attempt = 0;
  let delay = baseDelayMs;
  // eslint-disable-next-line no-constant-condition
  while (true) {
    try {
      return await importFn();
    } catch (error) {
      if (attempt >= retries) {
        throw error;
      }
      attempt++;
      await sleep(delay);
      delay *= 2;
    }
  }
}

/**
 * Layer 2 of the never-blank design (see index.html watchdog for Layer 0, main.tsx's
 * `vite:preloadError` handler for the sibling recovery path for non-route chunks).
 *
 * `React.lazy` gives up after a single failed dynamic import. Against an app-hosting layer
 * that can serve a slow/stalled/truncated chunk (the same failure mode behind the white-screen
 * incident — see the split_blueprint_bundle plan), one failed fetch would otherwise permanently
 * break that route until a manual reload. This wraps the import with `importWithRetry` so a
 * transient stall self-heals without user action. If every retry fails, it re-throws so the
 * nearest `ErrorBoundary` shows its Reload UI instead of an infinite spinner.
 */
export function lazyWithRetry<T extends ComponentType>(
  importFn: () => Promise<{ default: T }>,
  options?: ImportRetryOptions
): ReturnType<typeof lazy<T>> {
  return lazy(() => importWithRetry(importFn, options));
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
