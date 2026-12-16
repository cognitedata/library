/**
 * Time Series utilities for CDF operations
 *
 * Following patterns from:
 * - learning/javascript-sdk/fetch-timeseries-datapoints.md
 * - learning/react/fetch-timeseries-with-react-query.md
 */

import type { CogniteClient } from "@cognite/sdk";

import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { createLogger } from "@/utils/logger";

const log = createLogger("timeseries");

// ============================================================================
// Types
// ============================================================================

/**
 * A single data point from a time series
 */
export interface TimeSeriesDataPoint {
  timestamp: number;
  value: number | string;
}

/**
 * Aggregated data point
 */
export interface AggregatedDataPoint {
  timestamp: number;
  average?: number;
  min?: number;
  max?: number;
  count?: number;
  sum?: number;
  interpolation?: number;
  stepInterpolation?: number;
}

/**
 * Options for fetching time series data
 */
export interface FetchTimeSeriesOptions {
  start?: number | string | Date;
  end?: number | string | Date;
  limit?: number;
  aggregates?: Array<
    "average" | "min" | "max" | "count" | "sum" | "interpolation" | "stepInterpolation"
  >;
  granularity?: string;
}

/**
 * Latest value from a time series
 */
export interface LatestTimeSeriesValue {
  externalId: string;
  value: number | string;
  timestamp: number;
  isString: boolean;
  /** Source unit text reported by the datapoints API. */
  unit?: string;
  /** Units catalog reference reported by the datapoints API. */
  unitExternalId?: string;
}

// ============================================================================
// Fetching Functions
// ============================================================================

type DatapointsRetrieveItem =
  | { id: number; before: number }
  | { externalId: string; before: number }
  | { instanceId: { space: string; externalId: string }; before: number };

function datapointsRetrieveItemKey(
  item:
    | { id: number }
    | { externalId: string }
    | { instanceId: { space: string; externalId: string } }
): string {
  if ("id" in item) return `id:${item.id}`;
  if ("instanceId" in item) {
    return `inst:${item.instanceId.space}/${item.instanceId.externalId}`;
  }
  return `ext:${item.externalId}`;
}

/** Ordered identifiers to try when resolving datapoints for a DMS timeseries instance. */
export function datapointRetrieveCandidatesForInstance(
  ts: CogniteTimeSeriesInstance,
  beforeMs: number
): DatapointsRetrieveItem[] {
  const seen = new Set<string>();
  const out: DatapointsRetrieveItem[] = [];
  const add = (
    item:
      | { id: number }
      | { externalId: string }
      | { instanceId: { space: string; externalId: string } }
  ) => {
    const key = datapointsRetrieveItemKey(item);
    if (seen.has(key)) return;
    seen.add(key);
    out.push({ ...item, before: beforeMs } as DatapointsRetrieveItem);
  };

  const hasInstanceIdCandidate = Boolean(ts.space && ts.space !== "unknown" && ts.externalId);

  // DMS instanceId is authoritative for migrated series — batch and per-item both start here.
  if (hasInstanceIdCandidate) {
    add({ instanceId: { space: ts.space!, externalId: ts.externalId! } });
  }

  const id = ts.id;
  if (typeof id === "number" && Number.isFinite(id) && id > 0) {
    add({ id });
  }

  const src =
    ts.sourceId != null && String(ts.sourceId).trim() !== "" ? String(ts.sourceId).trim() : "";
  if (src && /^\d+$/.test(src)) {
    add({ id: Number(src) });
  }

  // Legacy CDF externalId from sourceId — only when there is no DMS instanceId (avoids 400s on
  // stale mappings left behind after a series moved to a new data model instance).
  if (!hasInstanceIdCandidate && src && !/^\d+$/.test(src) && src !== ts.externalId) {
    add({ externalId: src });
  }

  if (ts.externalId && !hasInstanceIdCandidate) {
    add({ externalId: ts.externalId });
  }

  return out;
}

/** Build a datapoints API item from a DMS time series instance.
 *
 * Resolution order (first candidate from {@link datapointRetrieveCandidatesForInstance}):
 * 1. DMS `instanceId` — authoritative for DMS-native time series
 * 2. Numeric CDF resource `id`
 * 3. `sourceId` as numeric id
 * 4. `sourceId` as string externalId (legacy CDF-only series)
 * 5. DMS `externalId` as CDF externalId (legacy CDF-only series)
 */
export function datapointsRetrieveItemForInstance(
  ts: CogniteTimeSeriesInstance,
  beforeMs: number
): DatapointsRetrieveItem {
  const candidates = datapointRetrieveCandidatesForInstance(ts, beforeMs);
  if (candidates.length === 0) {
    return { externalId: ts.externalId, before: beforeMs };
  }
  return candidates[0]!;
}

/** Same resolution as above but without `before` — for retrieve / aggregated calls. */
function datapointsItemForInstance(
  ts: CogniteTimeSeriesInstance
): { id: number } | { externalId: string } | { instanceId: { space: string; externalId: string } } {
  const item = datapointsRetrieveItemForInstance(ts, 0);
  if ("id" in item) return { id: item.id };
  if ("instanceId" in item) return { instanceId: item.instanceId };
  return { externalId: item.externalId };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/**
 * Fetches data points from a time series
 *
 * @example
 * ```typescript
 * const datapoints = await fetchTimeSeriesDatapoints(sdk, 'my-timeseries', {
 *   start: new Date(Date.now() - 24 * 60 * 60 * 1000),
 *   end: new Date(),
 *   limit: 1000,
 * });
 * ```
 */
export async function fetchTimeSeriesDatapoints(
  sdk: CogniteClient,
  seriesOrExternalId: string | CogniteTimeSeriesInstance,
  options: FetchTimeSeriesOptions = {}
): Promise<TimeSeriesDataPoint[]> {
  const {
    start = Date.now() - 24 * 60 * 60 * 1000, // 24 hours ago
    end = Date.now(),
    limit = 1000,
  } = options;

  const item =
    typeof seriesOrExternalId === "string"
      ? { externalId: seriesOrExternalId }
      : datapointsItemForInstance(seriesOrExternalId);

  const response = await sdk.datapoints.retrieve({
    items: [item],
    start,
    end,
    limit,
  });

  if (!response?.[0]?.datapoints) {
    return [];
  }

  return response[0].datapoints.map((point) => {
    // Type guard: check if it's a raw datapoint (has 'value' property)
    const hasValue = isRecord(point) && "value" in point;
    const rawValue = hasValue ? point.value : undefined;
    const value = typeof rawValue === "number" || typeof rawValue === "string" ? rawValue : 0;

    return {
      timestamp:
        typeof point.timestamp === "number" ? point.timestamp : new Date(point.timestamp).getTime(),
      value,
    };
  });
}

/**
 * Fetches aggregated data points from a time series
 *
 * @example
 * ```typescript
 * const aggregated = await fetchAggregatedDatapoints(sdk, 'my-timeseries', {
 *   start: new Date(Date.now() - 7 * 24 * 60 * 60 * 1000),
 *   end: new Date(),
 *   aggregates: ['average', 'min', 'max'],
 *   granularity: '1h',
 * });
 * ```
 */
export async function fetchAggregatedDatapoints(
  sdk: CogniteClient,
  seriesOrExternalId: string | CogniteTimeSeriesInstance,
  options: FetchTimeSeriesOptions = {}
): Promise<AggregatedDataPoint[]> {
  const {
    start = Date.now() - 7 * 24 * 60 * 60 * 1000, // 7 days ago
    end = Date.now(),
    limit = 1000,
    aggregates = ["average"],
    granularity = "1h",
  } = options;

  const baseItem =
    typeof seriesOrExternalId === "string"
      ? { externalId: seriesOrExternalId }
      : datapointsItemForInstance(seriesOrExternalId);

  try {
    const response = await sdk.datapoints.retrieve({
      items: [
        {
          ...baseItem,
          aggregates,
          granularity,
        },
      ],
      start,
      end,
      limit,
    });

    if (!response?.[0]?.datapoints) {
      return [];
    }

    return response[0].datapoints.map((point) => {
      const result: AggregatedDataPoint = {
        timestamp:
          typeof point.timestamp === "number"
            ? point.timestamp
            : new Date(point.timestamp).getTime(),
      };

      // Extract available aggregates
      if (isRecord(point)) {
        if ("average" in point && typeof point.average === "number") result.average = point.average;
        if ("min" in point && typeof point.min === "number") result.min = point.min;
        if ("max" in point && typeof point.max === "number") result.max = point.max;
        if ("count" in point && typeof point.count === "number") result.count = point.count;
        if ("sum" in point && typeof point.sum === "number") result.sum = point.sum;
        if ("interpolation" in point && typeof point.interpolation === "number")
          result.interpolation = point.interpolation;
        if ("stepInterpolation" in point && typeof point.stepInterpolation === "number")
          result.stepInterpolation = point.stepInterpolation;
      }

      return result;
    });
  } catch (error: unknown) {
    // String timeseries don't support aggregates — this is expected, not an error.
    const isStringTsError =
      isRecord(error) &&
      error.code === 400 &&
      typeof error.message === "string" &&
      error.message.toLowerCase().includes("string time series");
    if (!isStringTsError) {
      const key =
        typeof seriesOrExternalId === "string" ? seriesOrExternalId : seriesOrExternalId.externalId;
      log.error(`[fetchAggregatedDatapoints] Error fetching aggregated data for ${key}:`, error);
    }
    return [];
  }
}

export { formatAbsoluteTimestamp as formatTimestamp } from "@/utils/datetime";

/**
 * Formats a numeric value with appropriate precision
 */
export function formatValue(value: number, decimals = 2, unit = ""): string {
  const formatted = value.toFixed(decimals);
  return unit ? `${formatted} ${unit}` : formatted;
}

/** Shown where a series has no reading. */
export const NO_READING = "—";

/**
 * A latest reading as text, the same on the chip (its longest form), the cards and the Inspector:
 * numbers with two decimals, text as it is, then the unit.
 */
export function formatReading(value: number | string | null | undefined, unit?: string): string {
  if (value === undefined || value === null || value === "") return NO_READING;
  const suffix = unit?.trim() ? ` ${unit.trim()}` : "";
  return typeof value === "number"
    ? formatValue(value, 2, unit?.trim() ?? "")
    : `${value}${suffix}`;
}
