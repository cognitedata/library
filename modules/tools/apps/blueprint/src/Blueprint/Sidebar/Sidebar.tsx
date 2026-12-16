import {
  type ShapeEvalRow,
  mergeEvalRowsFromBatchOutput,
} from "@/Blueprint/Blueprint/relation-eval-atom-merge";
import { canvasRuleGroupResultsAtom, latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { Inspector } from "@/Blueprint/Inspector";
import { Navigator } from "@/Blueprint/Navigator";
import { RuleGroupsDrawer } from "@/Blueprint/RuleGroupDrawer/RuleGroupsDrawer";
import { BlueprintUpdatesTab } from "@/Blueprint/components/BlueprintUpdatesTab/BlueprintUpdatesTab";
import { RecommendationBlock } from "@/Blueprint/components/RecommendationBlock/RecommendationBlock";
import { TIME_SERIES_LABEL_TITLE } from "@/Blueprint/consts/timeSeriesLabel";
import {
  useAssetCardFieldStorageKey,
  useBuiltInCardFields,
  useTimeSeriesCardFieldStorageKey,
} from "@/Blueprint/hooks/useBuiltInCardFields";
import type { PinnedAssetCard, PinnedTimeSeriesCard } from "@/Blueprint/state";
import {
  activeBlueprintAtom,
  pinnedAssetCardsAtom,
  pinnedTimeSeriesCardsAtom,
  resolveRuleGraphBlueprint,
} from "@/Blueprint/state";
import {
  effectiveFillForAlertSegment,
  findMatchingRuleForAlertSegment,
} from "@/Blueprint/utils/alert-segment-utils";
import { RULE_DETAIL_FIELDS } from "@/Blueprint/utils/card-field-groups";
import { alertFillTier, alertFillTierToSidebarSeverity } from "@/Blueprint/utils/fill-alert";
import { resolveRuleDetailValues } from "@/Blueprint/utils/rule-detail-values";
import {
  isTsThresholdRuleGroupForSidebarAlerts,
  resolveTsDisplayRuleGroupIds,
} from "@/Blueprint/utils/rule-thresholds";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/aura/collapsible";
import { selectedShapesAtom } from "@/ornate/state";
import { cn } from "@/utils";
import { Button, Tooltip } from "@cognite/cogs.js";
import {
  IconAlertTriangle,
  IconChevronRight,
  IconFile,
  IconFilter,
  IconLayoutSidebar,
  IconRefresh,
} from "@tabler/icons-react";
import { type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useRecoilValue, useSetRecoilState } from "recoil";

import { v4 as uuid } from "uuid";
import { SidebarInnerContent, SidebarTabBar, SidebarTabSlot, SidebarWrapper } from "./elements";
import {
  type AssetAlertRow,
  type GroupedAssetAlert,
  groupAssetAlertsByRule,
  sortTimeSeriesAlertRows,
} from "./groupAssetAlertsByResource";
import { type UpdatesTabRequest, updatesTabRequestAtom } from "./state";
import type { SidebarContentProps, SidebarProps } from "./types";

type AlertRow = AssetAlertRow;
type SidebarTab = "data" | "rules" | "alerts" | "updates";

const TAB_BADGE_CLASS =
  "shrink-0 rounded-full px-1.5 py-0.5 text-[10px] font-semibold tabular-nums";

/**
 * A tab: only the open one shows its name; the others show icon and count, so their name is in a
 * tooltip that opens at once (and is the button's accessible name).
 */
function SidebarTabButton({
  label,
  icon,
  active,
  badge,
  badgeClassName,
  onClick,
}: {
  label: string;
  icon: ReactNode;
  active: boolean;
  badge: number;
  badgeClassName: string;
  onClick: () => void;
}) {
  return (
    <SidebarTabSlot $active={active}>
      <Tooltip content={label} position="bottom" enterDelay={0} disabled={active}>
        <button
          type="button"
          aria-selected={active}
          aria-label={label}
          className={cn(
            "flex min-w-0 flex-1 items-center justify-center gap-1 rounded-md border px-2 py-1.5 text-xs font-medium transition-colors",
            active
              ? "border-gray-200 bg-gray-100 text-gray-900"
              : "border-transparent text-gray-600 hover:bg-gray-50"
          )}
          onClick={onClick}
        >
          {icon}
          <span className={cn("truncate", !active && "hidden")}>{label}</span>
          <span className={cn(TAB_BADGE_CLASS, badgeClassName)}>{badge}</span>
        </button>
      </Tooltip>
    </SidebarTabSlot>
  );
}

function findShapeAttrs(
  shapeId: string,
  ornateShapes: unknown[] | undefined
): Record<string, unknown> | undefined {
  if (!Array.isArray(ornateShapes)) return undefined;
  const nodes = ornateShapes as Array<{ attrs?: Record<string, unknown> }>;
  for (const node of nodes) {
    if (node.attrs?.id === shapeId) {
      return node.attrs;
    }
  }
  return undefined;
}

export const Sidebar = ({
  shapes,
  externalId,
  onAddFile,
  canAddDocuments = false,
  onExistingFileClicked,
  onExistingAssetClicked,
  onShapeClicked,
  onOpenPopulateTimeSeries,
  onOpenPopulateDocuments,
  onOpenAssetCard,
  onOpenTimeSeriesCard,
  onHide,
  updates,
  isVisible,
}: SidebarProps) => {
  return (
    <SidebarWrapper>
      <SidebarContent
        shapes={shapes}
        externalId={externalId}
        onAddFile={onAddFile}
        canAddDocuments={canAddDocuments}
        onExistingFileClicked={onExistingFileClicked}
        onExistingAssetClicked={onExistingAssetClicked}
        onShapeClicked={onShapeClicked}
        onOpenPopulateTimeSeries={onOpenPopulateTimeSeries}
        onOpenPopulateDocuments={onOpenPopulateDocuments}
        onOpenAssetCard={onOpenAssetCard}
        onOpenTimeSeriesCard={onOpenTimeSeriesCard}
        onHide={onHide}
        updates={updates}
        isVisible={isVisible}
      />
    </SidebarWrapper>
  );
};

const SidebarContent = ({
  shapes,
  externalId,
  onAddFile,
  canAddDocuments,
  onExistingFileClicked,
  onExistingAssetClicked,
  onShapeClicked,
  onOpenPopulateTimeSeries,
  onOpenPopulateDocuments,
  onOpenAssetCard,
  onOpenTimeSeriesCard,
  onHide,
  updates,
  isVisible = true,
}: SidebarContentProps) => {
  const selectedShapes = useRecoilValue(selectedShapesAtom);
  const latestRuleEvaluation = useRecoilValue(latestRuleEvaluationAtom);
  const canvasRuleGroupResults = useRecoilValue(canvasRuleGroupResultsAtom);
  const activeBlueprint = useRecoilValue(activeBlueprintAtom);
  const setPinnedTsCards = useSetRecoilState(pinnedTimeSeriesCardsAtom);
  const setPinnedAssetCards = useSetRecoilState(pinnedAssetCardsAtom);
  const [activeTab, setActiveTab] = useState<SidebarTab>("data");
  const updatesTabRequest = useRecoilValue(updatesTabRequestAtom);
  const handledTabRequestRef = useRef(updatesTabRequest?.nonce);
  const [updatesScrollTo, setUpdatesScrollTo] = useState<UpdatesTabRequest>();
  const hasUpdates = updates !== undefined;
  const prevSelectedShapeCountRef = useRef(0);
  const [tsAlertsOpen, setTsAlertsOpen] = useState(false);
  const [assetAlertsOpen, setAssetAlertsOpen] = useState(false);
  const [expandedAssetResourceKeys, setExpandedAssetResourceKeys] = useState<Set<string>>(
    () => new Set()
  );
  const tsCardFieldStorageKey = useTimeSeriesCardFieldStorageKey();
  const { visibleBuiltInFields: tsRuleDetailFields } = useBuiltInCardFields(
    tsCardFieldStorageKey,
    RULE_DETAIL_FIELDS
  );
  const assetCardFieldStorageKey = useAssetCardFieldStorageKey();
  const { visibleBuiltInFields: assetRuleDetailFields } = useBuiltInCardFields(
    assetCardFieldStorageKey,
    RULE_DETAIL_FIELDS
  );

  // Pre-built once per ornateShapes change — O(N) build replaces O(N²) scan inside eval useMemo.
  // Also pre-computes ruleAlertLabel so getRuleAlertShapeLabel (which calls findAttrsInExport,
  // an O(N) linear scan) is never called inside the O(evaluation.length) loop at line ~138.
  const shapeAttrsByIdMap = useMemo(() => {
    const shapes =
      (activeBlueprint?.ornateShapes as Array<{ attrs?: Record<string, unknown> }>) ?? [];
    // First pass: build attrs map for O(1) parentFileId lookups inside label computation.
    const attrsById = new Map<string, Record<string, unknown>>();
    for (const node of shapes) {
      const attrs = node.attrs as Record<string, unknown> | undefined;
      const id = attrs?.id;
      if (id && typeof id === "string") attrsById.set(id, attrs ?? {});
    }
    // Second pass: build the full map including pre-computed rule alert label.
    const map = new Map<
      string,
      {
        resourceName?: string;
        tsExternalId?: string;
        isTs: boolean;
        isAsset: boolean;
        ruleAlertLabel: string;
      }
    >();
    for (const [id, attrs] of attrsById) {
      const coreAsset = typeof attrs.coreAssetName === "string" ? attrs.coreAssetName.trim() : "";
      const coreTs =
        typeof attrs.coreTimeseriesName === "string" ? attrs.coreTimeseriesName.trim() : "";
      const type = attrs.type as string | undefined;
      const rawName = typeof attrs.name === "string" ? attrs.name.trim() : "";
      const isGeometricMarkup =
        type === "RECT" || type === "LINE" || type === "CIRCLE" || type === "PATH";
      const isDiagramRuleAnchor =
        rawName === "drawing" ||
        (isGeometricMarkup && !attrs.coreTimeseriesExternalId && !attrs.coreAssetExternalId);
      let ruleAlertLabel = id;
      if (isDiagramRuleAnchor) {
        const parentFileId = attrs.parentFileId;
        if (parentFileId !== undefined && parentFileId !== null) {
          const parentAttrs = attrsById.get(String(parentFileId));
          if (parentAttrs?.type === "FILE_URL") {
            const fn = parentAttrs.fileName;
            ruleAlertLabel =
              typeof fn === "string" && fn.trim() ? `${fn.trim()} · markup` : "Document · markup";
          } else {
            ruleAlertLabel = "Diagram markup";
          }
        } else {
          ruleAlertLabel = "Diagram markup";
        }
      } else if (coreTs) {
        ruleAlertLabel = coreTs;
      } else if (coreAsset) {
        ruleAlertLabel = coreAsset;
      }
      map.set(id, {
        resourceName: coreAsset || coreTs,
        tsExternalId:
          typeof attrs.coreTimeseriesExternalId === "string"
            ? attrs.coreTimeseriesExternalId.trim()
            : undefined,
        isTs: Boolean(attrs.coreTimeseriesExternalId),
        isAsset: Boolean(attrs.coreAssetExternalId),
        ruleAlertLabel,
      });
    }
    return map;
  }, [activeBlueprint?.ornateShapes]);

  const { tsExceedances, groupedAssetAlerts } = useMemo(() => {
    const ruleGraphBlueprint = resolveRuleGraphBlueprint(activeBlueprint);
    const evaluationFromAtom = latestRuleEvaluation ?? [];
    const evaluation: ShapeEvalRow[] =
      Object.keys(canvasRuleGroupResults).length > 0
        ? mergeEvalRowsFromBatchOutput(
            evaluationFromAtom,
            canvasRuleGroupResults,
            ruleGraphBlueprint
          )
        : evaluationFromAtom;
    const tsRows: AlertRow[] = [];
    const assetRows: AlertRow[] = [];
    if (!ruleGraphBlueprint)
      return { tsExceedances: tsRows, groupedAssetAlerts: groupAssetAlertsByRule(assetRows) };

    const groupById = new Map((ruleGraphBlueprint.ruleGroups ?? []).map((g) => [g.id, g]));

    // Track unique (resourceName, ruleGroupId) pairs to avoid duplicate alerts
    const uniqueAlerts = new Map<string, AlertRow & { isTs: boolean; isAsset: boolean }>();
    const tsDisplayGroupIdsByShape = new Map<string, Set<string>>();

    for (const row of evaluation) {
      const shapeAttrs = shapeAttrsByIdMap.get(row.shapeKey) ?? {
        isTs: false,
        isAsset: false,
        ruleAlertLabel: row.shapeKey,
      };
      // Pre-computed in shapeAttrsByIdMap — avoids O(N) findAttrsInExport call per row.
      const shapeLabel = shapeAttrs.ruleAlertLabel ?? row.shapeKey;
      const { resourceName, isTs: shapeIsTs, isAsset: shapeIsAsset, tsExternalId } = shapeAttrs;

      let allowedTsGroupIds: Set<string> | undefined;
      if (shapeIsTs) {
        let cached = tsDisplayGroupIdsByShape.get(row.shapeKey);
        if (!cached) {
          cached = new Set(
            resolveTsDisplayRuleGroupIds(
              ruleGraphBlueprint,
              row.shapeKey,
              tsExternalId ?? null,
              row.output
            )
          );
          tsDisplayGroupIdsByShape.set(row.shapeKey, cached);
        }
        allowedTsGroupIds = cached;
      }

      for (const o of row.output) {
        if (!o.id || o.error) continue;
        if (!String(o.expression ?? "").trim()) continue;

        const g = groupById.get(o.id);
        if (!g) continue;

        const rule = findMatchingRuleForAlertSegment(o, g);
        const fillTier = alertFillTier(effectiveFillForAlertSegment(o, g, rule));
        if (!fillTier) continue;

        // TS: same eligibility as the TS inspector card — persisted assignments, tag match,
        // and canvas-fired threshold groups (bulk-apply may color without shapeRuleGroups).
        if (shapeIsTs && (!o.id || !allowedTsGroupIds?.has(o.id))) continue;

        // For TS shapes, only alert when the group contains a threshold/range rule on latest_value.
        if (shapeIsTs && !isTsThresholdRuleGroupForSidebarAlerts(g)) continue;

        // Use resourceName + ruleGroupId as unique key to consolidate per asset/TS & rule
        const uniqueKey = `${resourceName ?? "unknown"}:${o.id}`;

        const alertRow: AlertRow & { isTs: boolean; isAsset: boolean } = {
          key: uniqueKey,
          shapeKey: row.shapeKey,
          shapeLabel,
          groupName: g?.name ?? o.id,
          groupId: o.id,
          severity: alertFillTierToSidebarSeverity(fillTier),
          ruleDetails: resolveRuleDetailValues(o, g),
          resourceName,
          isTs: shapeIsTs,
          isAsset: shapeIsAsset,
        };

        // Only add if we haven't seen this asset+rule combination yet
        if (!uniqueAlerts.has(uniqueKey)) {
          uniqueAlerts.set(uniqueKey, alertRow);
        }
      }
    }

    // Split consolidated alerts into TS and asset rows
    for (const row of uniqueAlerts.values()) {
      const { isTs, isAsset, ...alert } = row;
      if (isTs) {
        tsRows.push(alert);
      } else if (isAsset) {
        assetRows.push(alert);
      }
    }

    const grouped = groupAssetAlertsByRule(assetRows);

    return {
      tsExceedances: sortTimeSeriesAlertRows(tsRows),
      groupedAssetAlerts: grouped,
    };
  }, [latestRuleEvaluation, canvasRuleGroupResults, activeBlueprint, shapeAttrsByIdMap]);

  useEffect(() => {
    void activeBlueprint?.externalId;
    setExpandedAssetResourceKeys(new Set());
  }, [activeBlueprint?.externalId]);

  useEffect(() => {
    const count = selectedShapes.length;
    const newlySelected = count > 0 && prevSelectedShapeCountRef.current === 0;
    const shouldSwitchToData = newlySelected && activeTab !== "rules" && activeTab !== "updates";
    if (shouldSwitchToData) {
      setActiveTab("data");
    }
    prevSelectedShapeCountRef.current = count;
  }, [selectedShapes, activeTab]);

  // Entry points (a sheet's "Check this sheet for updates") ask for the Updates tab, scrolled to a sheet.
  useEffect(() => {
    if (!updatesTabRequest || updatesTabRequest.nonce === handledTabRequestRef.current) return;
    handledTabRequestRef.current = updatesTabRequest.nonce;
    if (!hasUpdates) return;
    setActiveTab("updates");
    setUpdatesScrollTo(updatesTabRequest);
  }, [updatesTabRequest, hasUpdates]);

  useEffect(() => {
    if (!hasUpdates && activeTab === "updates") setActiveTab("data");
  }, [hasUpdates, activeTab]);

  // A scroll request belongs to one visit of the tab: leaving it drops what was never handled.
  useEffect(() => {
    if (activeTab !== "updates") setUpdatesScrollTo(undefined);
  }, [activeTab]);

  const clearUpdatesScrollTo = useCallback(() => setUpdatesScrollTo(undefined), []);

  const fileShapeCount = useMemo(() => {
    const ornateShapes =
      (activeBlueprint?.ornateShapes as Array<{ attrs?: { type?: string } }>) ?? [];
    return ornateShapes.filter((s) => s.attrs?.type === "FILE_URL").length;
  }, [activeBlueprint?.ornateShapes]);

  const rulesCount = activeBlueprint?.ruleGroups?.length ?? 0;
  const alertsCount = tsExceedances.length + groupedAssetAlerts.length;

  const hasHighRiskAlerts =
    tsExceedances.some((e) => e.severity === "high risk") ||
    groupedAssetAlerts.some((e) => e.severity === "high risk");

  const dataBody =
    selectedShapes.length > 0 ? (
      <Inspector onShapeClicked={onShapeClicked} />
    ) : (
      <Navigator
        shapes={shapes}
        externalId={externalId}
        onShapeClicked={onShapeClicked}
        onAddFile={onAddFile}
        canAddDocuments={canAddDocuments}
        onExistingFileClicked={onExistingFileClicked}
        onExistingAssetClicked={onExistingAssetClicked}
        onOpenPopulateTimeSeries={onOpenPopulateTimeSeries}
        onOpenPopulateDocuments={onOpenPopulateDocuments}
      />
    );

  const subsectionTriggerClass =
    "flex w-full shrink-0 items-center justify-between gap-1 border-0 bg-white px-2 py-1.5 text-left text-xs font-semibold uppercase tracking-wide text-gray-600 hover:bg-gray-50";

  const openAlertShape = useCallback(
    (shapeKey: string) => {
      onShapeClicked(shapeKey);
      if (!activeBlueprint) return;
      const attrs = findShapeAttrs(shapeKey, activeBlueprint.ornateShapes);
      if (attrs?.coreTimeseriesExternalId) {
        const tsCard: PinnedTimeSeriesCard = {
          id: uuid(),
          shapeId: shapeKey,
          timeSeriesExternalId: String(attrs.coreTimeseriesExternalId),
          timeSeriesSpace:
            typeof attrs.coreTimeseriesSpace === "string" ? attrs.coreTimeseriesSpace : undefined,
          timeSeriesName:
            typeof attrs.coreTimeseriesName === "string"
              ? attrs.coreTimeseriesName
              : String(attrs.coreTimeseriesExternalId),
          position: { x: 100, y: 100 },
        };
        setPinnedAssetCards([]);
        setPinnedTsCards([tsCard]);
        onOpenTimeSeriesCard?.(tsCard);
      } else if (attrs?.coreAssetExternalId) {
        const assetCard: PinnedAssetCard = {
          id: uuid(),
          assetExternalId: String(attrs.coreAssetExternalId),
          assetSpace: typeof attrs.coreAssetSpace === "string" ? attrs.coreAssetSpace : undefined,
          assetName:
            typeof attrs.coreAssetName === "string"
              ? attrs.coreAssetName
              : String(attrs.coreAssetExternalId),
          shapeId: shapeKey,
          position: { x: 100, y: 100 },
        };
        setPinnedTsCards([]);
        setPinnedAssetCards([assetCard]);
        onOpenAssetCard?.(assetCard);
      }
    },
    [
      activeBlueprint,
      onShapeClicked,
      onOpenAssetCard,
      onOpenTimeSeriesCard,
      setPinnedAssetCards,
      setPinnedTsCards,
    ]
  );

  const toggleAssetResourceExpanded = useCallback((groupKey: string) => {
    setExpandedAssetResourceKeys((prev) => {
      const next = new Set(prev);
      if (next.has(groupKey)) next.delete(groupKey);
      else next.add(groupKey);
      return next;
    });
  }, []);

  const renderAlertList = (items: AlertRow[]) =>
    items.length === 0 ? (
      <p className="px-2 py-3 text-xs text-gray-500">No active exceedances.</p>
    ) : (
      <ul className="divide-y divide-gray-100">
        {items.map((a) => (
          <li key={a.key} className="px-2 py-2">
            <button
              type="button"
              className="flex w-full min-w-0 cursor-pointer items-start gap-2 rounded px-0.5 py-0.5 text-left text-xs text-gray-800 hover:bg-gray-50"
              onClick={() => openAlertShape(a.shapeKey)}
            >
              <span
                className={cn(
                  "mt-1 size-2 shrink-0 rounded-full",
                  a.severity === "high risk" ? "bg-red-500" : "bg-amber-500"
                )}
                aria-hidden
              />
              <span className="min-w-0 flex-1 leading-snug">
                {a.resourceName && (
                  <>
                    <span className="font-medium">{a.resourceName}</span>
                    <br />
                  </>
                )}
                <span className="line-clamp-2 break-words text-gray-600" title={a.groupName}>
                  {a.groupName}
                </span>
              </span>
            </button>
            {tsRuleDetailFields.length > 0 && (
              <div className="mt-2 min-w-0 pl-4">
                <RecommendationBlock
                  values={a.ruleDetails ?? {}}
                  visibleFields={tsRuleDetailFields}
                />
              </div>
            )}
          </li>
        ))}
      </ul>
    );

  const renderGroupedAssetAlerts = (groups: GroupedAssetAlert[]) =>
    groups.length === 0 ? (
      <p className="px-2 py-3 text-xs text-gray-500">No active exceedances.</p>
    ) : (
      <ul className="divide-y divide-gray-100">
        {groups.map((g) => {
          const expanded = expandedAssetResourceKeys.has(g.groupKey);
          const borderSeverity =
            g.severity === "high risk" ? "border-l-red-500" : "border-l-amber-500";
          return (
            <li key={g.groupKey} className="px-2 py-2">
              <div className={cn("overflow-hidden rounded border-l-2 bg-gray-50", borderSeverity)}>
                <button
                  type="button"
                  className="flex w-full min-w-0 items-stretch text-left text-gray-800 hover:bg-gray-100"
                  aria-expanded={expanded}
                  aria-controls={`asset-alert-assets-${g.groupKey}`}
                  onClick={() => toggleAssetResourceExpanded(g.groupKey)}
                >
                  <span className="flex shrink-0 items-center justify-center px-1 py-2 text-gray-600">
                    <IconChevronRight
                      className={cn(
                        "size-4 shrink-0 text-gray-500 transition-transform",
                        expanded && "rotate-90"
                      )}
                      aria-hidden
                    />
                    <span className="sr-only">{expanded ? "Collapse" : "Expand"} assets</span>
                  </span>
                  <span className="flex min-w-0 flex-1 items-center gap-2 px-1 py-2 text-xs">
                    <span
                      className={cn(
                        "size-2 shrink-0 rounded-full",
                        g.severity === "high risk" ? "bg-red-500" : "bg-amber-500"
                      )}
                      aria-hidden
                    />
                    <span
                      className="min-w-0 flex-1 line-clamp-2 break-words font-medium leading-snug"
                      title={g.groupName}
                    >
                      {g.groupName}
                    </span>
                    <span className="shrink-0 rounded-full bg-gray-200 px-1.5 py-0.5 text-[10px] font-semibold tabular-nums text-gray-800">
                      {g.assetCount}
                    </span>
                  </span>
                </button>
                {assetRuleDetailFields.length > 0 && (
                  <div className="min-w-0 px-3 pb-2 pl-8">
                    <RecommendationBlock
                      values={g.ruleDetails ?? {}}
                      visibleFields={assetRuleDetailFields}
                    />
                  </div>
                )}
                {expanded ? (
                  <ul
                    id={`asset-alert-assets-${g.groupKey}`}
                    className="divide-y divide-gray-100 border-t border-gray-100 bg-white"
                  >
                    {g.assets.map((a) => (
                      <li key={a.key}>
                        <button
                          type="button"
                          className="flex w-full min-w-0 cursor-pointer items-center gap-2 px-3 py-2 pl-8 text-left text-xs text-gray-800 hover:bg-gray-50"
                          onClick={() => openAlertShape(a.shapeKey)}
                        >
                          <span
                            className={cn(
                              "size-2 shrink-0 rounded-full",
                              a.severity === "high risk" ? "bg-red-500" : "bg-amber-500"
                            )}
                            aria-hidden
                          />
                          <span className="min-w-0 flex-1 truncate text-gray-700">
                            {a.resourceName}
                          </span>
                        </button>
                      </li>
                    ))}
                  </ul>
                ) : null}
              </div>
            </li>
          );
        })}
      </ul>
    );

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <SidebarTabBar className="items-center gap-1 p-1.5">
        {onHide ? (
          <Button type="ghost" aria-label="Hide sidebar" aria-expanded onClick={onHide}>
            <IconLayoutSidebar className="size-4" aria-hidden />
          </Button>
        ) : null}
        <SidebarTabButton
          label="Data"
          icon={<IconFile className="size-3.5 shrink-0" aria-hidden />}
          active={activeTab === "data"}
          badge={fileShapeCount}
          badgeClassName="bg-gray-200 text-gray-800"
          onClick={() => setActiveTab("data")}
        />
        <SidebarTabButton
          label="Rules"
          icon={<IconFilter className="size-3.5 shrink-0" aria-hidden />}
          active={activeTab === "rules"}
          badge={rulesCount}
          badgeClassName="bg-gray-200 text-gray-800"
          onClick={() => setActiveTab("rules")}
        />
        <SidebarTabButton
          label="Alerts"
          icon={<IconAlertTriangle className="size-3.5 shrink-0" aria-hidden />}
          active={activeTab === "alerts"}
          badge={alertsCount}
          badgeClassName={
            alertsCount > 0
              ? hasHighRiskAlerts
                ? "bg-red-600 text-white"
                : "bg-amber-600 text-white"
              : "bg-gray-200 text-gray-800"
          }
          onClick={() => {
            document.dispatchEvent(new CustomEvent("flush-deferred-sidebar-eval"));
            setActiveTab("alerts");
          }}
        />
        {updates ? (
          <SidebarTabButton
            label="Updates"
            icon={<IconRefresh className="size-3.5 shrink-0" aria-hidden />}
            active={activeTab === "updates"}
            badge={updates.newCount}
            badgeClassName={
              updates.newCount > 0 ? "bg-blue-600 text-white" : "bg-gray-200 text-gray-800"
            }
            onClick={() => setActiveTab("updates")}
          />
        ) : null}
      </SidebarTabBar>

      <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
        {activeTab === "data" ? (
          <SidebarInnerContent $scroll={selectedShapes.length > 0 ? "auto" : "hidden"}>
            {dataBody}
          </SidebarInnerContent>
        ) : null}
        <SidebarInnerContent $hidden={activeTab !== "rules"}>
          <RuleGroupsDrawer />
        </SidebarInnerContent>
        {activeTab === "updates" && updates && isVisible ? (
          <SidebarInnerContent $scroll="hidden">
            <BlueprintUpdatesTab
              updates={updates}
              scrollTo={updatesScrollTo}
              onScrollHandled={clearUpdatesScrollTo}
            />
          </SidebarInnerContent>
        ) : null}
        {activeTab === "alerts" ? (
          <SidebarInnerContent className="flex min-h-0 flex-col px-0 pb-0 pt-0">
            <Collapsible
              open={tsAlertsOpen}
              onOpenChange={setTsAlertsOpen}
              className={cn(
                "flex min-h-0 flex-col overflow-hidden border-b border-gray-100",
                tsAlertsOpen ? "min-h-0 flex-1" : "shrink-0"
              )}
            >
              <CollapsibleTrigger className={cn(subsectionTriggerClass, "group")} type="button">
                <span className="flex min-w-0 flex-1 items-center gap-1.5">
                  <IconChevronRight
                    className={cn(
                      "size-3.5 shrink-0 text-gray-500 transition-transform",
                      tsAlertsOpen && "rotate-90"
                    )}
                    aria-hidden
                  />
                  <span className="min-w-0 truncate">
                    {TIME_SERIES_LABEL_TITLE} ({tsExceedances.length})
                  </span>
                </span>
              </CollapsibleTrigger>
              <CollapsibleContent className="flex min-h-0 flex-1 flex-col overflow-hidden data-[state=closed]:hidden">
                <SidebarInnerContent className="px-2">
                  {renderAlertList(tsExceedances)}
                </SidebarInnerContent>
              </CollapsibleContent>
            </Collapsible>

            <Collapsible
              open={assetAlertsOpen}
              onOpenChange={setAssetAlertsOpen}
              className={cn(
                "flex min-h-0 flex-col overflow-hidden",
                assetAlertsOpen ? "min-h-0 flex-1" : "shrink-0"
              )}
            >
              <CollapsibleTrigger className={cn(subsectionTriggerClass, "group")} type="button">
                <span className="flex min-w-0 flex-1 items-center gap-1.5">
                  <IconChevronRight
                    className={cn(
                      "size-3.5 shrink-0 text-gray-500 transition-transform",
                      assetAlertsOpen && "rotate-90"
                    )}
                    aria-hidden
                  />
                  <span className="min-w-0 truncate">Assets ({groupedAssetAlerts.length})</span>
                </span>
              </CollapsibleTrigger>
              <CollapsibleContent className="flex min-h-0 flex-1 flex-col overflow-hidden data-[state=closed]:hidden">
                <SidebarInnerContent className="px-2">
                  {renderGroupedAssetAlerts(groupedAssetAlerts)}
                </SidebarInnerContent>
              </CollapsibleContent>
            </Collapsible>
          </SidebarInnerContent>
        ) : null}
      </div>
    </div>
  );
};
