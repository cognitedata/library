import { isShortcutDebugEnabled } from "./debug-shortcuts";

/**
 * Timing spans for slow flows (save, split, rule changes, …). Always recorded as
 * `performance.measure` entries named `bp:<name>` so tests and Playwright can read them; logged
 * to the console only while the `blueprint.debugShortcuts` switch is on.
 */
export function perfSpan(name: string): () => number {
  const start = typeof performance !== "undefined" ? performance.now() : Date.now();
  return () => {
    const end = typeof performance !== "undefined" ? performance.now() : Date.now();
    const duration = end - start;
    try {
      performance.measure(`bp:${name}`, { start, end });
    } catch {
      // `measure` with options is missing in some test environments; the duration still returns.
    }
    if (isShortcutDebugEnabled()) {
      // eslint-disable-next-line no-console
      console.info(`[perf] ${name}: ${Math.round(duration)} ms`);
    }
    return duration;
  };
}

/** Time an async function as one span. */
export async function timed<T>(name: string, fn: () => Promise<T>): Promise<T> {
  const end = perfSpan(name);
  try {
    return await fn();
  } finally {
    end();
  }
}

let longTaskObserver: PerformanceObserver | undefined;

/** Logs main-thread tasks over 200 ms while the debug switch is on. Safe to call repeatedly. */
export function watchLongTasks(): void {
  if (longTaskObserver || typeof PerformanceObserver === "undefined") return;
  if (!isShortcutDebugEnabled()) return;
  try {
    longTaskObserver = new PerformanceObserver((list) => {
      for (const entry of list.getEntries()) {
        if (entry.duration > 200) {
          // eslint-disable-next-line no-console
          console.info(`[perf] long task: ${Math.round(entry.duration)} ms`);
        }
      }
    });
    longTaskObserver.observe({ type: "longtask", buffered: false });
  } catch {
    longTaskObserver = undefined;
  }
}
