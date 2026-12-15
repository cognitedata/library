/**
 * Shared DMS throttling: retry transient errors, cap concurrent leaf calls, pool fan-out work.
 */

import { getLimits } from "@/app-config";
import { createLogger } from "@/utils/logger";

const log = createLogger("dms-concurrency");

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function getHttpStatus(error: unknown): number | undefined {
  if (!error || typeof error !== "object") {
    return undefined;
  }
  const e = error as { status?: number; code?: number };
  if (typeof e.status === "number") {
    return e.status;
  }
  if (typeof e.code === "number" && e.code >= 400 && e.code < 600) {
    return e.code;
  }
  return undefined;
}

function errorText(e: unknown): string {
  if (!e || typeof e !== "object") return "";
  const o = e as { message?: unknown; errorMessage?: unknown };
  const m = o.message ?? o.errorMessage;
  return typeof m === "string" ? m : "";
}

/** True for HTTP overload / quota responses we should backoff-retry (incl. DMS CRUD rate text). */
export function isRetryableDmsError(e: unknown): boolean {
  const status = getHttpStatus(e);
  if (status === 408 || status === 429 || status === 503 || status === 502 || status === 504) {
    return true;
  }
  const msg = errorText(e).toLowerCase();
  if (msg.includes("maximum rate") && msg.includes("crud")) {
    return true;
  }
  if (msg.includes("exceeded maximum rate") && msg.includes("try again")) {
    return true;
  }
  return false;
}

/** Exponential backoff with full jitter in [base, 2×base), capped at 8000ms after jitter. */
export function dmsRetryBackoffDelayMs(attempt: number): number {
  const baseDelayMs = getLimits().dmsRetryBaseMs * 2 ** (attempt - 1);
  const jitteredDelayMs = baseDelayMs + Math.random() * baseDelayMs;
  return Math.min(8000, jitteredDelayMs);
}

export async function withDmsRetry<T>(
  label: string,
  fn: () => Promise<T>,
  maxAttempts = getLimits().dmsRetryMax
): Promise<T> {
  let lastError: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      return await fn();
    } catch (e) {
      lastError = e;
      if (!isRetryableDmsError(e) || attempt === maxAttempts) {
        throw e;
      }
      const delayMs = dmsRetryBackoffDelayMs(attempt);
      const status = getHttpStatus(e);
      log.warn(
        `[DMS] ${label} failed (${status ?? "?"}), retry ${attempt}/${maxAttempts - 1} in ${delayMs}ms`
      );
      await sleep(delayMs);
    }
  }
  throw lastError;
}

function createAsyncSemaphore(maxConcurrent: number) {
  let active = 0;
  const waiters: Array<() => void> = [];

  const acquire = () =>
    new Promise<void>((resolve) => {
      if (active < maxConcurrent) {
        active += 1;
        resolve();
      } else {
        waiters.push(() => {
          active += 1;
          resolve();
        });
      }
    });

  const release = () => {
    active -= 1;
    const next = waiters.shift();
    if (next) next();
  };

  return {
    async run<T>(fn: () => Promise<T>): Promise<T> {
      await acquire();
      try {
        return await fn();
      } finally {
        release();
      }
    },
  } as { run: <T>(fn: () => Promise<T>) => Promise<T> };
}

/**
 * Global cap for concurrent DMS `instances.*` / `datapoints.*` leaf calls.
 * Large projects enforce an RPS (requests-per-second) rate limit shared across all project callers.
 * Raised from 2 -> 3 (2026-09, load/save/delete perf pass): measured evidence showed READ-heavy
 * batch loops (loadShapeRuleGroupAssignments, delete gather) are throttled to `min(local pool,
 * this cap)`, and both were set to 2, so the cap - not the local pool - was the real bottleneck.
 * The write path (save) upserts nodes and edges as two separate phases (nodes fully complete
 * before edges start) to avoid `autoCreateDirectRelations` races across concurrent chunks, at
 * local pool sizes of 2 (nodes) and 3 (edges) - see NODE_UPSERT_CONCURRENCY / EDGE_UPSERT_CONCURRENCY
 * in blueprint-dms.service.ts - so it benefits from this cap too. withDmsRetry's exponential
 * backoff is the 429 backstop; kept the bump modest (3, not 4+) to avoid sustained 429s now that
 * comment + relation fetches also route through this semaphore.
 */
let dmsLeafSemaphore: { run: <T>(fn: () => Promise<T>) => Promise<T> } | undefined;

function getDmsLeafSemaphore() {
  if (!dmsLeafSemaphore) {
    dmsLeafSemaphore = createAsyncSemaphore(getLimits().dmsLeafConcurrency);
  }
  return dmsLeafSemaphore;
}

export async function withDmsLeafRetry<T>(
  label: string,
  fn: () => Promise<T>,
  maxAttempts = getLimits().dmsRetryMax
): Promise<T> {
  return withDmsRetry(label, () => getDmsLeafSemaphore().run(fn), maxAttempts);
}

export async function runWithPool<T, R>(
  items: T[],
  poolSize: number,
  task: (item: T, index: number) => Promise<R>
): Promise<R[]> {
  if (items.length === 0) {
    return [];
  }
  const results: R[] = new Array(items.length);
  const size = Math.max(1, Math.min(poolSize, items.length));
  let next = 0;
  await Promise.all(
    Array.from({ length: size }, async () => {
      for (;;) {
        const i = next++;
        if (i >= items.length) {
          break;
        }
        results[i] = await task(items[i], i);
      }
    })
  );
  return results;
}

export type DeleteInstancesResilientOptions = {
  /** Max items per delete request before split-on-timeout fallback. Default 100. */
  chunkSize?: number;
  /** Concurrent chunk deletes. Default 3. */
  poolSize?: number;
  /** Label prefix for retry logging. */
  label?: string;
};

async function deleteChunkResilient<T>(
  deleteFn: (items: T[]) => Promise<unknown>,
  items: T[],
  label: string,
  maxAttempts = 5
): Promise<void> {
  if (items.length === 0) {
    return;
  }
  try {
    await withDmsLeafRetry(label, () => deleteFn(items), maxAttempts);
  } catch (err) {
    if (items.length > 1 && isRetryableDmsError(err)) {
      const mid = Math.ceil(items.length / 2);
      await deleteChunkResilient(
        deleteFn,
        items.slice(0, mid),
        `${label} (split 1/2)`,
        maxAttempts
      );
      await deleteChunkResilient(deleteFn, items.slice(mid), `${label} (split 2/2)`, maxAttempts);
      return;
    }
    throw err;
  }
}

/**
 * Deletes DMS instances in small chunks with retry and split-on-timeout fallback.
 * When a chunk still fails with a retryable error (e.g. 408) after retries, it is
 * halved recursively down to single-item deletes.
 */
export async function deleteInstancesResilient<T>(
  deleteFn: (items: T[]) => Promise<unknown>,
  items: T[],
  options: DeleteInstancesResilientOptions = {}
): Promise<void> {
  if (items.length === 0) {
    return;
  }
  const { chunkSize = 100, poolSize = 3, label = "delete instances" } = options;
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += chunkSize) {
    chunks.push(items.slice(i, i + chunkSize));
  }
  await runWithPool(chunks, poolSize, (chunk, index) =>
    deleteChunkResilient(deleteFn, chunk, `${label} chunk ${index + 1}/${chunks.length}`)
  );
}
