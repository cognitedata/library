import { getHiddenTimeSeriesPrefixes } from "@/config/customerSettings";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";

/** Display tag for a time series instance (name preferred over externalId). */
export function timeSeriesTag(ts: CogniteTimeSeriesInstance): string {
  const name = ts.name != null ? String(ts.name).trim() : "";
  if (name) return name;
  const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
  return externalId;
}

/** Group instances by display tag. */
export function groupByTag(
  series: CogniteTimeSeriesInstance[]
): Map<string, CogniteTimeSeriesInstance[]> {
  const groups = new Map<string, CogniteTimeSeriesInstance[]>();
  for (const ts of series) {
    const tag = timeSeriesTag(ts);
    if (!tag) continue;
    const list = groups.get(tag) ?? [];
    list.push(ts);
    groups.set(tag, list);
  }
  return groups;
}

function hasUsableInstanceId(ts: CogniteTimeSeriesInstance): boolean {
  const space = ts.space != null ? String(ts.space).trim() : "";
  const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
  return Boolean(space && space !== "unknown" && externalId);
}

/**
 * The prefix that marks `externalId` as a duplicate copy, or null. Prefixes come from
 * `app.json` `customerConfig.hiddenTimeSeriesPrefixes` (none by default).
 */
export function hiddenDuplicatePrefix(
  externalId: string,
  prefixes: readonly string[] = getHiddenTimeSeriesPrefixes()
): string | null {
  const lower = externalId.toLowerCase();
  return prefixes.find((prefix) => prefix && lower.startsWith(prefix)) ?? null;
}

export function isHiddenDuplicateCopy(
  externalId: string,
  prefixes: readonly string[] = getHiddenTimeSeriesPrefixes()
): boolean {
  return hiddenDuplicatePrefix(externalId, prefixes) != null;
}

/** Drop prefixed copies whose unprefixed externalId is also in the list. */
export function dropHiddenDuplicateCopies<T extends { externalId?: string | null }>(
  series: T[],
  prefixes: readonly string[] = getHiddenTimeSeriesPrefixes()
): T[] {
  if (prefixes.length === 0) return series;
  const canonical = new Set(
    series
      .map((ts) => String(ts.externalId ?? "").trim())
      .filter((id) => id && !isHiddenDuplicateCopy(id, prefixes))
  );
  return series.filter((ts) => {
    const id = String(ts.externalId ?? "").trim();
    const prefix = hiddenDuplicatePrefix(id, prefixes);
    if (prefix == null) return true;
    return !canonical.has(id.slice(prefix.length));
  });
}

type TimeSeriesWithSpace = { externalId?: string | null; space?: string | null };

/** Drop prefixed copies and exact space:externalId duplicates from merged time series lists. */
export function dedupeTimeSeriesInstances<T extends TimeSeriesWithSpace>(
  series: T[],
  prefixes: readonly string[] = getHiddenTimeSeriesPrefixes()
): T[] {
  if (series.length <= 1) return series;
  const withoutCopies = dropHiddenDuplicateCopies(series, prefixes);
  const seen = new Set<string>();
  const result: T[] = [];
  for (const ts of withoutCopies) {
    const space = ts.space != null ? String(ts.space).trim() : "";
    const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
    const key = `${space}:${externalId}`;
    if (seen.has(key)) continue;
    seen.add(key);
    result.push(ts);
  }
  return result;
}

type CanonicalSelectionOptions = {
  hasDataByExternalId?: Map<string, boolean>;
  canvasExternalIds?: Set<string>;
  /** Defaults to `customerConfig.hiddenTimeSeriesPrefixes`. */
  hiddenPrefixes?: readonly string[];
};

function isOnCanvasInstance(
  ts: CogniteTimeSeriesInstance,
  canvasExternalIds: Set<string> | undefined
): boolean {
  if (!canvasExternalIds || canvasExternalIds.size === 0) return false;
  const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
  return Boolean(externalId && canvasExternalIds.has(externalId));
}

function instanceHasData(
  ts: CogniteTimeSeriesInstance,
  hasDataByExternalId: Map<string, boolean> | undefined
): boolean {
  if (!hasDataByExternalId || !ts.externalId) return false;
  return hasDataByExternalId.get(String(ts.externalId).trim()) === true;
}

function compareCandidates(
  a: CogniteTimeSeriesInstance,
  b: CogniteTimeSeriesInstance,
  options: CanonicalSelectionOptions
): CogniteTimeSeriesInstance {
  const prefixes = options.hiddenPrefixes ?? getHiddenTimeSeriesPrefixes();
  const aExtId = a.externalId != null ? String(a.externalId).trim() : "";
  const bExtId = b.externalId != null ? String(b.externalId).trim() : "";
  const aCopy = isHiddenDuplicateCopy(aExtId, prefixes);
  const bCopy = isHiddenDuplicateCopy(bExtId, prefixes);
  if (aCopy !== bCopy) return aCopy ? b : a;

  const aHasData = instanceHasData(a, options.hasDataByExternalId);
  const bHasData = instanceHasData(b, options.hasDataByExternalId);
  if (aHasData !== bHasData) return aHasData ? a : b;

  const aOnCanvas = isOnCanvasInstance(a, options.canvasExternalIds);
  const bOnCanvas = isOnCanvasInstance(b, options.canvasExternalIds);
  if (aOnCanvas !== bOnCanvas) return aOnCanvas ? a : b;

  const aInstanceId = hasUsableInstanceId(a);
  const bInstanceId = hasUsableInstanceId(b);
  if (aInstanceId !== bInstanceId) return aInstanceId ? a : b;

  return a;
}

/** Pick one canonical instance per tag from a list of candidates. */
export function selectCanonicalFromGroup(
  candidates: CogniteTimeSeriesInstance[],
  options: CanonicalSelectionOptions = {}
): CogniteTimeSeriesInstance | undefined {
  if (candidates.length === 0) return undefined;
  return candidates.reduce((best, current) => compareCandidates(best, current, options));
}

/** Collapse a list to one canonical instance per display tag. */
export function selectCanonicalByTag(
  series: CogniteTimeSeriesInstance[],
  options: CanonicalSelectionOptions = {}
): CogniteTimeSeriesInstance[] {
  const deduped = dropHiddenDuplicateCopies(
    series,
    options.hiddenPrefixes ?? getHiddenTimeSeriesPrefixes()
  );
  const groups = groupByTag(deduped);
  const result: CogniteTimeSeriesInstance[] = [];
  for (const candidates of groups.values()) {
    const canonical = selectCanonicalFromGroup(candidates, options);
    if (canonical) result.push(canonical);
  }
  return result;
}

/** Collect externalIds for instances that share a tag with multiple candidates. */
export function externalIdsNeedingDataLookup(series: CogniteTimeSeriesInstance[]): string[] {
  const ids = new Set<string>();
  for (const candidates of groupByTag(series).values()) {
    if (candidates.length < 2) continue;
    for (const ts of candidates) {
      const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
      if (externalId) ids.add(externalId);
    }
  }
  return [...ids];
}

/** Which series have a latest value, by externalId (from `readLatestDatapoints`). */
export function hasDataMapFromLatest(
  series: CogniteTimeSeriesInstance[],
  latestByExternalId: Map<string, unknown | null | undefined>
): Map<string, boolean> {
  const map = new Map<string, boolean>();
  for (const ts of series) {
    const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
    if (!externalId) continue;
    map.set(externalId, latestByExternalId.get(externalId) != null);
  }
  return map;
}

export const UNLINKED_POPULATE_SHAPE_ID = "__unlinked__";
