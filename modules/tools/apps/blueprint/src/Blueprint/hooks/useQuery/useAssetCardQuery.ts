import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";

import { requireSdk } from "@/Blueprint/hooks/useQuery/queryUtils";
import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import { dedupeTimeSeriesInstances } from "@/Blueprint/utils/timeSeriesSource";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { fetchAndUnwrapInstances } from "@/utils/cdf";
import { retrieveAsset, retrieveTimeSeries } from "@/utils/cdf/cdm-helpers";
import type { CogniteAssetInstance, CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { createLogger } from "@/utils/logger";
import { CACHE_STALE_TIME, useSDK } from "@/utils/react";
import { fetchAggregatedDatapoints } from "@/utils/timeseries";

const log = createLogger("useAssetCardQuery");

const ASSET_DETAILS_QUERY_KEY = (externalId: string, instanceSpace?: string) => [
  "asset-card",
  "details",
  externalId,
  instanceSpace ?? "",
];

/** Shapes linked to a time series tag store `coreAssetExternalId` like `tag:HSK:...` — not a CogniteAsset externalId. */
function isTimeseriesTagLinkExternalId(externalId: string): boolean {
  return externalId.startsWith("tag:");
}

function normalizeNodeRefs(raw: unknown): Array<{ space: string; externalId: string }> {
  if (raw == null) return [];
  const arr = Array.isArray(raw) ? raw : [raw];
  const out: Array<{ space: string; externalId: string }> = [];
  for (const item of arr) {
    if (
      item &&
      typeof item === "object" &&
      "externalId" in item &&
      "space" in item &&
      typeof (item as { externalId: unknown }).externalId === "string" &&
      typeof (item as { space: unknown }).space === "string"
    ) {
      const e = item as { externalId: string; space: string };
      if (e.externalId && e.space) out.push(e);
    }
  }
  return out;
}

/** Extract timeseries direct-relation links from an asset instance. */
function timeseriesLinksFromAsset(
  asset: CogniteAssetInstance | null | undefined
): Array<{ space: string; externalId: string }> {
  if (!asset) return [];
  const a = asset as Record<string, unknown>;
  return normalizeNodeRefs(a.timeseries ?? a.timeSeries ?? a.time_series ?? a.TimeSeries);
}

/**
 * Retrieve asset details using the **Asset** view from application settings
 * (`dataModelSettings.Asset`), merged with the default CogniteAsset view.
 */
export const useAssetDetailsQuery = (externalId: string, instanceSpace?: string) => {
  const { sdk } = useSDK();
  const { config } = useAppConfig();
  const assetView = useMemo(() => resolvedAppView(config, "Asset"), [config]);
  const viewCacheKey = assetView
    ? `${assetView.space}/${assetView.externalId}@${assetView.version}`
    : "default";

  return useQuery({
    queryKey: [...ASSET_DETAILS_QUERY_KEY(externalId, instanceSpace), viewCacheKey],
    queryFn: async (): Promise<CogniteAssetInstance | null> => {
      requireSdk(sdk);
      if (isTimeseriesTagLinkExternalId(externalId)) {
        return null;
      }
      const asset = await retrieveAsset(sdk, externalId, instanceSpace, assetView);
      return asset ?? null;
    },
    enabled: !!sdk && !!externalId,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });
};

/**
 * Retrieve timeseries linked to an asset.
 *
 * Strategy:
 * 1. Direct `timeseries` relation links from the asset instance (when present).
 * 2. Reverse-lookup via the `assets` containsAny filter on CogniteTimeSeries.
 * Both paths run and merge — some Asset views carry stale direct links while
 * CogniteTimeSeries.assets holds the authoritative linkage.
 */
export const useAssetTimeSeriesQuery = (
  assetExternalId: string,
  instanceSpace: string | undefined,
  asset: CogniteAssetInstance | null | undefined,
  assetReady: boolean
) => {
  const { sdk } = useSDK();
  const { config } = useAppConfig();
  const tsView = useMemo(() => resolvedAppView(config, "Time Series"), [config]);

  const linksKey = timeseriesLinksFromAsset(asset ?? undefined)
    .map((l) => `${l.space}:${l.externalId}`)
    .join("|");

  const tsViewCacheKey = `${tsView.space}/${tsView.externalId}@${tsView.version}`;

  return useQuery({
    queryKey: [
      "asset-card",
      "timeseries",
      assetExternalId,
      instanceSpace ?? "",
      linksKey,
      tsViewCacheKey,
    ],
    queryFn: async (): Promise<CogniteTimeSeriesInstance[]> => {
      const client = requireSdk(sdk);

      const assetSpace = instanceSpace || getCdmSpace();
      const merged: CogniteTimeSeriesInstance[] = [];

      // Path 1: direct relation links from the asset instance
      const links = timeseriesLinksFromAsset(asset ?? undefined);
      if (links.length > 0) {
        const bySpace = new Map<string, string[]>();
        for (const l of links) {
          const list = bySpace.get(l.space) ?? [];
          list.push(l.externalId);
          bySpace.set(l.space, list);
        }
        for (const [space, externalIds] of bySpace) {
          const chunk = await retrieveTimeSeries(client, externalIds, space, tsView);
          merged.push(...chunk);
        }
      }

      // Path 2: reverse-lookup via containsAny on the assets property
      try {
        const rows = await fetchAndUnwrapInstances<CogniteTimeSeriesInstance>(client, tsView, {
          filter: {
            containsAny: {
              property: [tsView.space, `${tsView.externalId}/${tsView.version}`, "assets"],
              values: [{ space: assetSpace, externalId: assetExternalId }],
            },
          },
          limit: 100,
        });
        merged.push(...rows);
      } catch (error) {
        log.error("Error searching for time series:", error);
        if (merged.length === 0) return [];
      }

      return dedupeTimeSeriesInstances(merged);
    },
    enabled: !!sdk && !!assetExternalId && assetReady,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });
};

/**
 * Load a single CogniteTimeSeries instance (e.g. for TimeSeriesCard on canvas).
 */
export const useTimeSeriesDetailQuery = (
  externalId: string | undefined,
  instanceSpace: string | undefined,
  enabled: boolean
) => {
  const { sdk } = useSDK();
  const { config } = useAppConfig();
  const tsView = useMemo(() => resolvedAppView(config, "Time Series"), [config]);
  const tsViewCacheKey = `${tsView.space}/${tsView.externalId}@${tsView.version}`;

  return useQuery({
    queryKey: ["timeseries-detail", externalId ?? "", instanceSpace ?? "", tsViewCacheKey],
    queryFn: async (): Promise<CogniteTimeSeriesInstance | null> => {
      if (!externalId) {
        return null;
      }
      const client = requireSdk(sdk);
      const space = instanceSpace?.trim() ? instanceSpace : tsView.space;
      const rows = await retrieveTimeSeries(client, [externalId], space, tsView);
      return rows[0] ?? null;
    },
    enabled: !!sdk && !!externalId && enabled,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });
};

/** Time-series trend window for TimeSeriesCard (aggregates). */
export type TrendPeriod = "1m" | "3m" | "6m" | "1y" | "3y";

const TREND_PERIOD_DAYS: Record<TrendPeriod, number> = {
  "1m": 30,
  "3m": 90,
  "6m": 180,
  "1y": 365,
  "3y": 1095, // 365 * 3
};

/** Same window as `useTimeSeriesTrendQuery` — use for chart x-domain through “now”. */
export function getTrendTimeDomain(
  period: TrendPeriod,
  endMs: number = Date.now()
): { min: number; max: number } {
  const days = TREND_PERIOD_DAYS[period];
  return {
    min: endMs - days * 24 * 60 * 60 * 1000,
    max: endMs,
  };
}

function granularityForTrendPeriod(period: TrendPeriod): string {
  switch (period) {
    case "1m":
      return "12h";
    case "3m":
    case "6m":
    case "1y":
      return "1d";
    case "3y":
      return "7d";
    default:
      return "1d";
  }
}

function isStringTimeSeries(series: CogniteTimeSeriesInstance): boolean {
  const r = series as Record<string, unknown>;
  return r.isString === true || r.type === "string";
}

type TimeSeriesAggregatesMode = { mode: "trend"; period: TrendPeriod } | { mode: "sparkline" };

/** Shared aggregate datapoint fetch for trend chart and asset sparkline. */
function useTimeSeriesAggregatesQuery(
  series: CogniteTimeSeriesInstance,
  aggregatesMode: TimeSeriesAggregatesMode,
  enabled: boolean
) {
  const { sdk } = useSDK();
  const isString = isStringTimeSeries(series);

  const queryKey =
    aggregatesMode.mode === "trend"
      ? ([
          "timeseries-trend",
          series.externalId,
          series.space ?? "",
          aggregatesMode.period,
        ] as const)
      : (["asset-card", "sparkline", series.externalId] as const);

  return useQuery({
    queryKey,
    queryFn: async () => {
      const client = requireSdk(sdk);
      const end = Date.now();
      if (aggregatesMode.mode === "trend") {
        const { min: start } = getTrendTimeDomain(aggregatesMode.period, end);
        return fetchAggregatedDatapoints(client, series, {
          start,
          end,
          granularity: granularityForTrendPeriod(aggregatesMode.period),
          aggregates: ["average"],
        });
      }
      const start = end - 180 * 24 * 60 * 60 * 1000; // 6 months
      return fetchAggregatedDatapoints(client, series, {
        start,
        end,
        granularity: "1d",
        aggregates: ["average"],
      });
    },
    enabled: !!sdk && !!series.externalId && enabled && !isString,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });
}

/**
 * Aggregated datapoints for a configurable lookback (TimeSeriesCard).
 */
export const useTimeSeriesTrendQuery = (
  series: CogniteTimeSeriesInstance,
  period: TrendPeriod,
  enabled: boolean
) => useTimeSeriesAggregatesQuery(series, { mode: "trend", period }, enabled);

export const useAssetSparklineQuery = (series: CogniteTimeSeriesInstance, enabled: boolean) =>
  useTimeSeriesAggregatesQuery(series, { mode: "sparkline" }, enabled);

export type { CogniteAssetInstance, CogniteTimeSeriesInstance };
