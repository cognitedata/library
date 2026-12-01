import type { Aggregate } from '@cognite/sdk';

/** Maximum data points to retrieve per aggregated preview request. */
export const MAX_DATAPOINTS_LIMIT = 1000;

/** Maximum valid value threshold for filtering outliers. */
const MAX_VALID_VALUE = 1_000_000;

const PREVIEW_AGGREGATES: Aggregate[] = ['average', 'min', 'max', 'count'];

export interface ChartDatapoint {
  timestamp: number;
  value: number;
}

export interface ChartInputDatapoint {
  timestamp: number | string | Date;
  average?: number;
  value?: number | string;
}

interface DatapointsSeries {
  datapoints?: readonly ChartInputDatapoint[];
  unit?: string;
}

/**
 * Calculates the coarsest granularity that keeps data points at or below
 * MAX_DATAPOINTS_LIMIT for the given time window.
 */
export function calculateGranularity(startTime: number, endTime: number): string {
  const granularityMs = Math.ceil((endTime - startTime) / MAX_DATAPOINTS_LIMIT);

  const minuteMs = 60_000;
  const hourMs = 3_600_000;
  const dayMs = 86_400_000;

  if (granularityMs <= minuteMs) return '1m';
  if (granularityMs <= hourMs) return `${Math.ceil(granularityMs / minuteMs)}m`;
  if (granularityMs <= dayMs) return `${Math.ceil(granularityMs / hourMs)}h`;
  return `${Math.ceil(granularityMs / dayMs)}d`;
}

/** Returns start/end for the last N calendar months (inclusive of partial current month). */
export function getLastMonthsRange(months: number, now = new Date()): { start: Date; end: Date } {
  const end = new Date(now);
  const start = new Date(now);
  start.setMonth(start.getMonth() - months);
  return { start, end };
}

/** Returns start/end for the last N days ending at the given instant. */
export function getLastDaysRange(days: number, end = new Date()): { start: Date; end: Date } {
  const rangeEnd = new Date(end);
  const start = new Date(rangeEnd.getTime() - days * 24 * 60 * 60 * 1000);
  return { start, end: rangeEnd };
}

export interface DatapointInstanceRef {
  space: string;
  externalId: string;
}

export function buildAggregatedDatapointsRequest(
  instanceId: DatapointInstanceRef,
  start: Date,
  end: Date,
) {
  return {
    items: [
      {
        instanceId,
        includeStatus: true,
        ignoreBadDataPoints: false,
        treatUncertainAsBad: false,
      },
    ],
    start: start.getTime(),
    end: end.getTime(),
    granularity: calculateGranularity(start.getTime(), end.getTime()),
    aggregates: PREVIEW_AGGREGATES,
    limit: MAX_DATAPOINTS_LIMIT,
  };
}

const CHART_DATE_FORMAT: Intl.DateTimeFormatOptions = {
  dateStyle: 'medium',
  timeStyle: 'short',
};

export function formatChartDate(date: Date): string {
  return date.toLocaleString(undefined, CHART_DATE_FORMAT);
}

export function formatChartDateRange(start: Date, end: Date): string {
  return `${formatChartDate(start)} – ${formatChartDate(end)}`;
}

export function extractDatapointsSeries(result: unknown): DatapointsSeries | undefined {
  if (!result || typeof result !== 'object') return undefined;
  const series = Array.isArray(result)
    ? result
    : (result as { items?: DatapointsSeries[] }).items;
  return series?.[0];
}

function toTimestampMs(timestamp: number | string | Date): number {
  if (typeof timestamp === 'number') return timestamp;
  return new Date(timestamp).getTime();
}

function isValidValue(value: number): boolean {
  return Number.isFinite(value) && !Number.isNaN(value) && value < MAX_VALID_VALUE;
}

/** Maps raw CDF datapoints (raw or aggregated) into chart-friendly points. */
export function parseChartDatapoints(rawDatapoints: readonly ChartInputDatapoint[]): ChartDatapoint[] {
  const parsed: ChartDatapoint[] = [];

  for (const point of rawDatapoints) {
    const value = point.average ?? point.value;
    if (typeof value !== 'number' || !isValidValue(value)) continue;
    parsed.push({ timestamp: toTimestampMs(point.timestamp), value });
  }

  return parsed;
}
