import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { RuleGroup } from "@/Blueprint/typings";
import type { RulesRow } from "@/Blueprint/utils/parseRulesSpreadsheet";
import { setRuleGroupScope } from "@/Blueprint/utils/rule-targeting";
import {
  UNLINKED_POPULATE_SHAPE_ID,
  dedupeTimeSeriesInstances,
  externalIdsNeedingDataLookup,
  hasDataMapFromLatest,
  selectCanonicalByTag,
  timeSeriesTag,
} from "@/Blueprint/utils/timeSeriesSource";
import { getLimits } from "@/app-config";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { extractInstanceProps } from "@/utils/cdf";
import { searchTimeSeries } from "@/utils/cdf/cdm-helpers";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import { readLatestDatapoints } from "@/utils/cdf/data-sources/time-series-latest";
import { runWithPool, withDmsLeafRetry, withDmsRetry } from "@/utils/cdf/dms-concurrency";
import { CACHE_STALE_TIME, useSDK } from "@/utils/react";
import type { CogniteClient } from "@cognite/sdk";
import { useQuery } from "@tanstack/react-query";
import { useCallback, useMemo, useState } from "react";
import { v4 as uuid } from "uuid";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Extract the 'assets' direct-relation list from a timeseries instance. */
function normalizeAssetRefs(
  ts: CogniteTimeSeriesInstance
): Array<{ space: string; externalId: string }> {
  const raw = (ts as Record<string, unknown>).assets;
  if (!raw) return [];
  const arr = Array.isArray(raw) ? raw : [raw];
  return arr.filter(
    (item): item is { space: string; externalId: string } =>
      item != null &&
      typeof item === "object" &&
      typeof (item as { externalId?: unknown }).externalId === "string" &&
      typeof (item as { space?: unknown }).space === "string"
  );
}

/** Stable key for a (shapeId, ts.externalId) pair in populate modal selection state */
function populateSelectionKey(shapeId: string, tsExternalId: string): string {
  return `${shapeId}::${tsExternalId}`;
}

function isTsOnCanvas(
  ts: CogniteTimeSeriesInstance,
  existingTsExternalIds: Set<string>,
  canvasTsTags: Set<string>
): boolean {
  const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
  if (externalId && existingTsExternalIds.has(externalId)) return true;
  const tag = timeSeriesTag(ts);
  return Boolean(tag && canvasTsTags.has(tag));
}

async function resolveCanonicalTimeseries(
  sdk: CogniteClient,
  series: CogniteTimeSeriesInstance[],
  canvasExternalIds: Set<string>
): Promise<CogniteTimeSeriesInstance[]> {
  if (series.length === 0) return [];

  const lookupExternalIds = externalIdsNeedingDataLookup(series);
  let hasDataByExternalId: Map<string, boolean> | undefined;

  if (lookupExternalIds.length > 0) {
    const candidates = series.filter((ts) => {
      const externalId = ts.externalId != null ? String(ts.externalId).trim() : "";
      return externalId && lookupExternalIds.includes(externalId);
    });
    // The shared reader: by node, then the series' own classic id; unknown series are skipped.
    const refs = candidates.map((ts) => ({
      space: ts.space?.trim() || getCdmSpace(),
      externalId: String(ts.externalId).trim(),
      id: typeof ts.id === "number" ? ts.id : undefined,
    }));
    const readings = await readLatestDatapoints(sdk, refs);
    const latestByExternalId = new Map<string, unknown>();
    for (const ref of refs) {
      const reading = readings.get(instanceKey(ref));
      if (reading) latestByExternalId.set(ref.externalId, reading);
    }
    hasDataByExternalId = hasDataMapFromLatest(candidates, latestByExternalId);
  }

  return selectCanonicalByTag(series, { hasDataByExternalId, canvasExternalIds });
}

function filterAssetListToCanonical(
  series: CogniteTimeSeriesInstance[],
  canonicalByTag: Map<string, CogniteTimeSeriesInstance>
): CogniteTimeSeriesInstance[] {
  const result: CogniteTimeSeriesInstance[] = [];
  const seenTags = new Set<string>();
  for (const ts of series) {
    const tag = timeSeriesTag(ts);
    if (!tag || seenTags.has(tag)) continue;
    const canonical = canonicalByTag.get(tag);
    if (!canonical || canonical.externalId !== ts.externalId) continue;
    seenTags.add(tag);
    result.push(canonical);
  }
  return result;
}

async function listTimeseriesNodes(
  sdk: CogniteClient,
  tsView: ReturnType<typeof resolvedAppView>,
  filter: Parameters<CogniteClient["instances"]["list"]>[0]["filter"]
) {
  const allRaw: Awaited<ReturnType<typeof sdk.instances.list>>["items"] = [];
  let nextCursor: string | undefined;
  do {
    const resp = await withDmsLeafRetry("populateTimeSeries instances.list", () =>
      sdk.instances.list({
        instanceType: "node",
        sources: [
          {
            source: {
              type: "view",
              space: tsView.space,
              externalId: tsView.externalId,
              version: tsView.version,
            },
          },
        ],
        filter: filter as Parameters<typeof sdk.instances.list>[0]["filter"],
        limit: 1000,
        cursor: nextCursor,
      } as Parameters<typeof sdk.instances.list>[0])
    );
    allRaw.push(...resp.items);
    nextCursor = resp.nextCursor;
  } while (nextCursor);
  return allRaw;
}

function unwrapTimeseriesNodes(
  nodes: Awaited<ReturnType<typeof listTimeseriesNodes>>,
  tsView: ReturnType<typeof resolvedAppView>
): CogniteTimeSeriesInstance[] {
  return nodes.map((node) => extractInstanceProps<CogniteTimeSeriesInstance>(node, tsView));
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export type AssetWithTimeSeries = {
  /** Ornate shape ID of the asset shape on canvas */
  shapeId: string;
  assetExternalId: string;
  assetSpace: string;
  assetName: string;
  timeseries: CogniteTimeSeriesInstance[];
};

export type PopulateSelection = {
  /** Ornate shape ID of the parent asset, or {@link UNLINKED_POPULATE_SHAPE_ID} */
  shapeId: string;
  assetExternalId?: string;
  timeseries: CogniteTimeSeriesInstance;
};

export type UsePopulateTimeSeriesOptions = {
  canvasTsTags?: Set<string>;
  ruleTags?: string[];
  /** When false, linked/unlinked CDF queries do not run (e.g. modal closed). Defaults to true. */
  isOpen?: boolean;
};

const EMPTY_SET = new Set<string>();

// ---------------------------------------------------------------------------
// Hook
// ---------------------------------------------------------------------------

/**
 * Given a list of asset shapes currently on the canvas, fetches all linked
 * timeseries from CDF and exposes helpers to build rule groups from a
 * parsed rules spreadsheet.
 */
export function usePopulateTimeSeries(
  assetShapes: Array<{
    shapeId: string;
    assetExternalId: string;
    assetSpace?: string;
    assetName?: string;
  }>,
  existingTsExternalIds: Set<string> = EMPTY_SET,
  options: UsePopulateTimeSeriesOptions = {}
) {
  const { canvasTsTags = EMPTY_SET, ruleTags = [], isOpen = true } = options;
  const { sdk } = useSDK();
  const { config } = useAppConfig();
  // Selection = (picked by the active filter ∪ picked by hand) − unpicked by hand. A filter
  // change only replaces its own picks, so hand-made choices always survive it.
  const [manualSelected, setManualSelected] = useState<Set<string>>(new Set());
  const [manualDeselected, setManualDeselected] = useState<Set<string>>(new Set());
  const [filterSelected, setFilterSelected] = useState<Set<string>>(new Set());
  const selectedItems = useMemo(() => {
    const out = new Set<string>();
    for (const key of filterSelected) if (!manualDeselected.has(key)) out.add(key);
    for (const key of manualSelected) if (!manualDeselected.has(key)) out.add(key);
    return out;
  }, [filterSelected, manualSelected, manualDeselected]);
  /** Pick (or unpick) keys by hand. */
  const setPicked = useCallback((keys: Iterable<string>, picked: boolean) => {
    const list = [...keys];
    if (list.length === 0) return;
    setManualSelected((prev) => {
      const next = new Set(prev);
      for (const key of list) {
        if (picked) next.add(key);
        else next.delete(key);
      }
      return next;
    });
    setManualDeselected((prev) => {
      const next = new Set(prev);
      for (const key of list) {
        if (picked) next.delete(key);
        else next.add(key);
      }
      return next;
    });
  }, []);

  const uniqueAssets = useMemo(() => {
    const seen = new Set<string>();
    return assetShapes.filter((a) => {
      if (seen.has(a.assetExternalId)) return false;
      seen.add(a.assetExternalId);
      return true;
    });
  }, [assetShapes]);

  const tsView = useMemo(() => resolvedAppView(config, "Time Series"), [config]);
  const ruleTagsKey = useMemo(
    () => [...new Set(ruleTags.map((t) => String(t).trim()).filter(Boolean))].sort().join("|"),
    [ruleTags]
  );

  const { data: assetsWithTs = [], isLoading: isLoadingLinked } = useQuery({
    queryKey: [
      "populate-timeseries",
      uniqueAssets.map((a) => `${a.assetSpace ?? getCdmSpace()}:${a.assetExternalId}`).join("|"),
      `${tsView.space}/${tsView.externalId}/${tsView.version}`,
      [...existingTsExternalIds].sort().join("|"),
    ],
    queryFn: async (): Promise<AssetWithTimeSeries[]> => {
      if (!sdk || uniqueAssets.length === 0) return [];

      const assetReferences = uniqueAssets.map((a) => ({
        space: a.assetSpace ?? getCdmSpace(),
        externalId: a.assetExternalId,
      }));

      const hasUnspecifiedSpaces = uniqueAssets.some((a) => !a.assetSpace);
      if (hasUnspecifiedSpaces) {
        console.warn(
          "[usePopulateTimeSeries] Asset space not specified for some assets; defaulting to cdf_cdm. Assets:",
          uniqueAssets.map((a) => ({ externalId: a.assetExternalId, space: a.assetSpace }))
        );
      }

      const filter = {
        containsAny: {
          property: [tsView.space, `${tsView.externalId}/${tsView.version}`, "assets"],
          values: assetReferences,
        },
      };

      const allRaw = await listTimeseriesNodes(sdk, tsView, filter);
      const allTs = unwrapTimeseriesNodes(allRaw, tsView);
      const canonicalAll = await resolveCanonicalTimeseries(sdk, allTs, existingTsExternalIds);
      const canonicalByTag = new Map(canonicalAll.map((ts) => [timeSeriesTag(ts), ts] as const));

      const byAsset = new Map<string, CogniteTimeSeriesInstance[]>();
      const byAssetTsSeen = new Map<string, Set<string>>();
      for (const ts of allTs) {
        const tsExternalId = ts.externalId;
        if (!tsExternalId) continue;
        for (const ref of normalizeAssetRefs(ts)) {
          const seenForAsset = byAssetTsSeen.get(ref.externalId) ?? new Set<string>();
          if (seenForAsset.has(tsExternalId)) continue;
          seenForAsset.add(tsExternalId);
          byAssetTsSeen.set(ref.externalId, seenForAsset);
          const list = byAsset.get(ref.externalId) ?? [];
          list.push(ts);
          byAsset.set(ref.externalId, list);
        }
      }

      return assetShapes
        .map((shape) => ({
          shapeId: shape.shapeId,
          assetExternalId: shape.assetExternalId,
          assetSpace: shape.assetSpace ?? getCdmSpace(),
          assetName: shape.assetName ?? shape.assetExternalId,
          timeseries: filterAssetListToCanonical(
            byAsset.get(shape.assetExternalId) ?? [],
            canonicalByTag
          ),
        }))
        .filter((a) => a.timeseries.length > 0);
    },
    enabled: !!sdk && isOpen && uniqueAssets.length > 0,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });

  const { data: unlinkedMatches = [], isLoading: isLoadingUnlinked } = useQuery({
    queryKey: [
      "populate-timeseries-unlinked",
      ruleTagsKey,
      `${tsView.space}/${tsView.externalId}/${tsView.version}`,
    ],
    queryFn: async (): Promise<CogniteTimeSeriesInstance[]> => {
      const uniqueTags = ruleTagsKey ? ruleTagsKey.split("|") : [];
      if (!sdk || uniqueTags.length === 0) return [];

      const perTag = await runWithPool(
        uniqueTags,
        getLimits().unlinkedSearchConcurrency,
        async (tag) => {
          const needle = tag.toLowerCase();
          try {
            const results = await withDmsRetry("populateTimeSeries search", () =>
              searchTimeSeries(sdk, tag, { limit: getLimits().unlinkedSearchLimit }, tsView)
            );
            return results.filter((ts) => (ts.name ?? "").toLowerCase().includes(needle));
          } catch {
            return [];
          }
        }
      );

      return dedupeTimeSeriesInstances(perTag.flat());
    },
    enabled: !!sdk && isOpen && ruleTags.length > 0,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });

  const unlinkedTimeseries = useMemo(() => {
    const linkedNames = new Set(
      assetsWithTs
        .flatMap((a) => a.timeseries.map((ts) => (ts.name ?? "").trim().toLowerCase()))
        .filter(Boolean)
    );
    return unlinkedMatches
      .filter((ts) => !isTsOnCanvas(ts, existingTsExternalIds, canvasTsTags))
      .filter((ts) => !linkedNames.has((ts.name ?? "").trim().toLowerCase()))
      .sort((a, b) => timeSeriesTag(a).localeCompare(timeSeriesTag(b)));
  }, [unlinkedMatches, assetsWithTs, existingTsExternalIds, canvasTsTags]);

  const isLoading = isLoadingLinked || isLoadingUnlinked;

  const isOnCanvas = useCallback(
    (ts: CogniteTimeSeriesInstance) => isTsOnCanvas(ts, existingTsExternalIds, canvasTsTags),
    [canvasTsTags, existingTsExternalIds]
  );

  const toggleItem = (shapeId: string, tsExternalId: string, ts?: CogniteTimeSeriesInstance) => {
    if (ts && isOnCanvas(ts)) return;
    if (!ts && existingTsExternalIds.has(tsExternalId)) return;
    const key = populateSelectionKey(shapeId, tsExternalId);
    setPicked([key], !selectedItems.has(key));
  };

  const selectAllForAsset = (shapeId: string, timeseries: CogniteTimeSeriesInstance[]) => {
    setPicked(
      timeseries
        .filter((ts) => !isOnCanvas(ts))
        .map((ts) => populateSelectionKey(shapeId, ts.externalId)),
      true
    );
  };

  const deselectAllForAsset = (shapeId: string, timeseries: CogniteTimeSeriesInstance[]) => {
    setPicked(
      timeseries.map((ts) => populateSelectionKey(shapeId, ts.externalId)),
      false
    );
  };

  const selectAllLinked = (assets: AssetWithTimeSeries[]) => {
    setPicked(
      assets.flatMap((asset) =>
        asset.timeseries
          .filter((ts) => !isOnCanvas(ts))
          .map((ts) => populateSelectionKey(asset.shapeId, ts.externalId))
      ),
      true
    );
  };

  const deselectAllLinked = (assets: AssetWithTimeSeries[]) => {
    setPicked(
      assets.flatMap((asset) =>
        asset.timeseries.map((ts) => populateSelectionKey(asset.shapeId, ts.externalId))
      ),
      false
    );
  };

  const selectAllUnlinked = (timeseries: CogniteTimeSeriesInstance[]) => {
    setPicked(
      timeseries
        .filter((ts) => !isOnCanvas(ts))
        .map((ts) => populateSelectionKey(UNLINKED_POPULATE_SHAPE_ID, ts.externalId)),
      true
    );
  };

  const deselectAllUnlinked = (timeseries: CogniteTimeSeriesInstance[]) => {
    setPicked(
      timeseries.map((ts) => populateSelectionKey(UNLINKED_POPULATE_SHAPE_ID, ts.externalId)),
      false
    );
  };

  const isSelected = useCallback(
    (shapeId: string, tsExternalId: string) =>
      selectedItems.has(populateSelectionKey(shapeId, tsExternalId)),
    [selectedItems]
  );

  const preSelectFromRules = useCallback(
    (rulesMap: Map<string, RulesRow[]>) => {
      const keys = new Set<string>();
      const ruleKeys = new Set(rulesMap.keys());
      for (const asset of assetsWithTs) {
        for (const ts of asset.timeseries) {
          if (isOnCanvas(ts)) continue;
          const tag = timeSeriesTag(ts);
          if (ruleKeys.has(ts.externalId) || (tag && ruleKeys.has(tag))) {
            keys.add(populateSelectionKey(asset.shapeId, ts.externalId));
          }
        }
      }
      // Only linked time series are auto-picked; unlinked matches stay opt-in.
      // Replaces only the previous filter's picks; an empty map clears them.
      setFilterSelected(keys);
    },
    [assetsWithTs, isOnCanvas]
  );

  const resetSelections = useCallback(() => {
    setManualSelected(new Set());
    setManualDeselected(new Set());
    setFilterSelected(new Set());
  }, []);

  const selections: PopulateSelection[] = useMemo(() => {
    const result: PopulateSelection[] = [];
    for (const asset of assetsWithTs) {
      for (const ts of asset.timeseries) {
        if (isOnCanvas(ts)) continue;
        if (isSelected(asset.shapeId, ts.externalId)) {
          result.push({
            shapeId: asset.shapeId,
            assetExternalId: asset.assetExternalId,
            timeseries: ts,
          });
        }
      }
    }
    for (const ts of unlinkedTimeseries) {
      if (isOnCanvas(ts)) continue;
      if (isSelected(UNLINKED_POPULATE_SHAPE_ID, ts.externalId)) {
        result.push({
          shapeId: UNLINKED_POPULATE_SHAPE_ID,
          timeseries: ts,
        });
      }
    }
    return result;
  }, [assetsWithTs, isOnCanvas, isSelected, unlinkedTimeseries]);

  const buildRuleGroups = (
    rulesMap: Map<string, RulesRow[]>,
    saveToLibrary: boolean
  ): { ruleGroups: RuleGroup[]; shapeAssignments: Record<string, string[]> } => {
    const groupMap = new Map<
      string,
      {
        group: RuleGroup;
        shapeIds: Set<string>;
        /** The series the group is for: its specific scope. */
        seriesIds: Set<string>;
        rulesBuilt: boolean;
      }
    >();

    const viewRef = resolvedAppView(config, "Time Series");

    for (const sel of selections) {
      const tag = timeSeriesTag(sel.timeseries);
      const rows =
        rulesMap.get(sel.timeseries.externalId) ?? (tag ? rulesMap.get(tag) : undefined) ?? [];
      if (rows.length === 0) continue;

      const ruleId = rows[0].ruleId;

      if (!groupMap.has(ruleId)) {
        groupMap.set(ruleId, {
          group: {
            id: uuid(),
            name: ruleId || `Rules from ${rows[0].equipmentTag}`,
            rules: [],
            enabled: true,
            isGlobal: saveToLibrary,
          },
          shapeIds: new Set(),
          seriesIds: new Set(),
          rulesBuilt: false,
        });
      }

      const entry = groupMap.get(ruleId)!;

      // Scope matches the externalId the new time series shape is linked to, not its name.
      if (sel.timeseries.externalId) entry.seriesIds.add(sel.timeseries.externalId);
      if (sel.shapeId !== UNLINKED_POPULATE_SHAPE_ID) {
        entry.shapeIds.add(sel.shapeId);
      }

      if (!entry.rulesBuilt) {
        entry.rulesBuilt = true;

        for (const row of rows) {
          const binding = {
            space: viewRef.space,
            view: viewRef.externalId,
            version: viewRef.version,
            property: "latest_value",
            extractor: "CURRENT_VALUE" as const,
          };

          const expression =
            row.minOrMax === "Min" ? `latest_value < ${row.value}` : `latest_value > ${row.value}`;

          const ruleMeta: Record<string, string> = {};
          if (row.description) ruleMeta.description = row.description;
          if (row.reason) ruleMeta.basis = row.reason;
          if (row.reference) ruleMeta.documentReference = row.reference;
          if (row.component) ruleMeta.component = row.component;
          if (row.units) ruleMeta.units = row.units;

          entry.group.rules.push({
            id: uuid(),
            type: "threshold",
            expression,
            output: { fill: "#ef4444" },
            propertyBinding: [binding],
            ...(Object.keys(ruleMeta).length > 0 ? { metadata: ruleMeta } : {}),
          });
        }
      }
    }

    const ruleGroups: RuleGroup[] = [];
    const shapeAssignments: Record<string, string[]> = {};

    for (const { group: built, shapeIds, seriesIds } of groupMap.values()) {
      // The one way scope is written; a group always has series here, so it is never "all".
      const group = setRuleGroupScope(built, [...seriesIds]);
      ruleGroups.push(group);
      for (const shapeId of shapeIds) {
        shapeAssignments[shapeId] = [...(shapeAssignments[shapeId] ?? []), group.id];
      }
    }

    return { ruleGroups, shapeAssignments };
  };

  return {
    assetsWithTs,
    unlinkedTimeseries,
    isLoading,
    isLoadingLinked,
    isLoadingUnlinked,
    selectedItems,
    selections,
    isSelected,
    isOnCanvas,
    toggleItem,
    selectAllForAsset,
    deselectAllForAsset,
    selectAllLinked,
    deselectAllLinked,
    selectAllUnlinked,
    deselectAllUnlinked,
    preSelectFromRules,
    resetSelections,
    buildRuleGroups,
  };
}

export { UNLINKED_POPULATE_SHAPE_ID };
