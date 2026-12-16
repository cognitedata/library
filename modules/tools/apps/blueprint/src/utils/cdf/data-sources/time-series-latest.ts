import { runWithPool, withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import { createLogger } from "@/utils/logger";
import type { CogniteClient, Datapoints, LatestDataBeforeRequest } from "@cognite/sdk";

import { type InstanceRef, instanceKey } from "./read-values";

const log = createLogger("data-sources");

/** A time series the app reads: its node, plus the classic ids older series may only answer to. */
export type TimeSeriesRef = InstanceRef & {
  /** Classic numeric id, when the node carries one. */
  id?: number;
  /** Classic externalId the series had before it moved to a data model node. */
  legacyExternalId?: string;
  /** Read the last datapoint before this time (ms) instead of now. */
  before?: number;
};

/** A series' latest datapoint, exactly as read (text stays text). */
export type LatestReading = {
  value: string | number;
  timestamp: number;
  isString: boolean;
  unit?: string;
  unitExternalId?: string;
};

const LATEST_BATCH_SIZE = 100;
const LATEST_CONCURRENCY = 3;

function toMillis(value: unknown): number {
  if (typeof value === "number") return value;
  if (value instanceof Date) return value.getTime();
  return new Date(String(value)).getTime();
}

function readingOf(series: Datapoints | undefined): LatestReading | null {
  const point = series?.datapoints?.[0] as { timestamp?: unknown; value?: unknown } | undefined;
  if (!point || point.value === undefined || point.value === null) return null;
  if (typeof point.value !== "number" && typeof point.value !== "string") return null;
  const meta = series as { unit?: unknown; unitExternalId?: unknown };
  return {
    value: point.value,
    timestamp: toMillis(point.timestamp),
    isString: series?.isString ?? typeof point.value === "string",
    ...(typeof meta.unit === "string" && meta.unit.trim() ? { unit: meta.unit } : {}),
    ...(typeof meta.unitExternalId === "string" && meta.unitExternalId.trim()
      ? { unitExternalId: meta.unitExternalId }
      : {}),
  };
}

/** The classic id to ask for when the node itself has no datapoints. */
function legacyItem(ref: TimeSeriesRef): { id: number } | { externalId: string } | undefined {
  if (typeof ref.id === "number" && Number.isFinite(ref.id) && ref.id > 0) return { id: ref.id };
  const legacy = ref.legacyExternalId?.trim();
  if (legacy) return /^\d+$/.test(legacy) ? { id: Number(legacy) } : { externalId: legacy };
  return undefined;
}

/** Collects the series (by `instanceKey`) whose latest read failed, as opposed to having no value. */
export type LatestFailures = { failedKeys: Set<string> };

async function retrieveLatestChunks(
  client: CogniteClient,
  items: LatestDataBeforeRequest[],
  label: string
): Promise<{ results: Datapoints[]; failedItems: LatestDataBeforeRequest[] }> {
  const chunks: LatestDataBeforeRequest[][] = [];
  for (let start = 0; start < items.length; start += LATEST_BATCH_SIZE) {
    chunks.push(items.slice(start, start + LATEST_BATCH_SIZE));
  }
  const failedItems: LatestDataBeforeRequest[] = [];
  const results = await runWithPool(chunks, LATEST_CONCURRENCY, (chunk) =>
    withDmsLeafRetry(`${label} (${chunk.length})`, () =>
      client.datapoints.retrieveLatest(chunk, { ignoreUnknownIds: true })
    ).catch((error: unknown) => {
      log.warn(`[data-sources] Couldn't read the latest value of ${chunk.length} series`, error);
      failedItems.push(...chunk);
      return [] as Datapoints[];
    })
  );
  return { results: results.flat(), failedItems };
}

/**
 * The latest datapoint of every series in `refs`, keyed by `instanceKey` (space and externalId), so
 * two series with the same externalId in different spaces never share a value.
 *
 * Every series is read the same way every time: by its node (`instanceId`), then, only if that gave
 * nothing, by its own classic id. Unknown series are skipped (`ignoreUnknownIds`), so one missing
 * series never hides the others. A series without a value maps to null; a missing value is never 0.
 * A read that FAILED (after retries) is not "no value": pass `failures` to learn which series it
 * hit (they still map to null here, so a caller that ignores `failures` behaves as before).
 */
export async function readLatestDatapoints(
  client: CogniteClient,
  refs: ReadonlyArray<TimeSeriesRef>,
  failures?: LatestFailures
): Promise<Map<string, LatestReading | null>> {
  const out = new Map<string, LatestReading | null>();
  const unique = new Map<string, TimeSeriesRef>();
  for (const ref of refs) {
    if (!ref.space || !ref.externalId) continue;
    const key = instanceKey(ref);
    if (!unique.has(key)) unique.set(key, ref);
  }
  if (unique.size === 0) return out;
  const before = Date.now();

  const failedKeys = new Set<string>();
  const { results: byNode, failedItems: failedNodeItems } = await retrieveLatestChunks(
    client,
    [...unique.values()].map((ref) => ({
      instanceId: { space: ref.space, externalId: ref.externalId },
      before: ref.before ?? before,
    })),
    "data-sources latest by node"
  );
  for (const item of failedNodeItems) {
    const inst = (item as { instanceId?: { space?: string; externalId?: string } }).instanceId;
    if (inst?.space && inst.externalId) {
      failedKeys.add(instanceKey({ space: inst.space, externalId: inst.externalId }));
    }
  }
  for (const series of byNode) {
    const inst = (series as { instanceId?: { space?: string; externalId?: string } }).instanceId;
    if (!inst?.space || !inst.externalId) continue;
    const key = instanceKey({ space: inst.space, externalId: inst.externalId });
    if (unique.has(key)) out.set(key, readingOf(series));
  }

  const legacyByItemKey = new Map<string, string[]>();
  const legacyItems: Array<({ id: number } | { externalId: string }) & { before: number }> = [];
  for (const [key, ref] of unique) {
    if (out.get(key)) continue;
    const item = legacyItem(ref);
    if (!item) continue;
    const itemKey = `${"id" in item ? `id:${item.id}` : `ext:${item.externalId}`}@${ref.before ?? before}`;
    const keys = legacyByItemKey.get(itemKey);
    if (keys) keys.push(key);
    else {
      legacyByItemKey.set(itemKey, [key]);
      legacyItems.push({ ...item, before: ref.before ?? before });
    }
  }
  if (legacyItems.length > 0) {
    const { results: byLegacy, failedItems: failedLegacyItems } = await retrieveLatestChunks(
      client,
      legacyItems,
      "data-sources latest by id"
    );
    for (const item of failedLegacyItems) {
      const legacy = item as { id?: number; externalId?: string; before?: number };
      const itemKey = `${legacy.id !== undefined ? `id:${legacy.id}` : `ext:${legacy.externalId}`}@${legacy.before}`;
      for (const key of legacyByItemKey.get(itemKey) ?? []) failedKeys.add(key);
    }
    // Results keep request order (unknown ids are left out): each result answers the first
    // request for the same series that hasn't been answered yet.
    const answered = new Set<number>();
    for (const series of byLegacy) {
      const index = legacyItems.findIndex(
        (item, i) =>
          !answered.has(i) &&
          (("id" in item && item.id === series.id) ||
            ("externalId" in item && item.externalId === series.externalId))
      );
      if (index < 0) continue;
      answered.add(index);
      const item = legacyItems[index];
      const itemKey = `${"id" in item ? `id:${item.id}` : `ext:${item.externalId}`}@${item.before}`;
      for (const key of legacyByItemKey.get(itemKey) ?? []) {
        if (!out.get(key)) out.set(key, readingOf(series));
      }
    }
  }

  for (const key of unique.keys()) if (!out.has(key)) out.set(key, null);
  // A series that did get a value from the other read is not failed.
  if (failures) for (const key of failedKeys) if (!out.get(key)) failures.failedKeys.add(key);
  return out;
}
