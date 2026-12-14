import { pendingToggleOnlyRef, resolveRuleGraphBlueprint } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import {
  computeRelationOverlayForNode,
  isAssetAnnotationNode,
  isAwaitingRelationCacheForShape,
  linkedShapeKeysForRelationOverlay,
  linkedShapeKeysFromBlueprintExport,
  resolveAssetRefForShapeKeyFromBlueprint,
  resolveAssetRefFromKonvaNode,
  resolveExplicitRuleGroupIdsForShape,
  shapeKeysWithRelationCacheEntry,
  timeseriesShapeKeysFromBlueprint,
} from "@/Blueprint/utils/relation-badge-from-cache";
import { buildPropertyBindingsByGroupId } from "@/Blueprint/utils/relation-icon-config";
import type { RelationQueryError } from "@/Blueprint/utils/relation-query";
import { hydrateRelationRefsFromQueryCache } from "@/Blueprint/utils/relation-query-cache";
import { konvaNodeRuleKey, ruleEvalShapeKeyCandidates } from "@/Blueprint/utils/rule-shape-keys";
import type { CogniteOrnate } from "@/ornate";
import { useQueryClient } from "@tanstack/react-query";
import type Konva from "konva";
import { useCallback, useEffect, useRef } from "react";
import type { MutableRefObject } from "react";
import {
  type RelationBadgeClickMetaIndex,
  cacheAllBadgeGroups,
  destroyAllRelationBadgeGroupsOnStage,
  hitTestRelationBadgeClick,
  isLiveRelationBadgeGroup,
  isPointerOverRelationBadge,
  relationBadgeLiveForDrawId,
  renderRelationBadges,
  repositionRelationBadgeGroup,
} from "./relation-badge-canvas";
import { shouldEmitBadgeOutputsUpdate } from "./relation-eval-atom-merge";
import { SCHEDULE_RULE_STATE_EVAL_EVENT } from "./useRuleGroupEvaluation";

export type RelationBadgeOverlayProps = {
  ornateViewer: MutableRefObject<CogniteOrnate | undefined>;
  blueprint: BlueprintDefinition | undefined;
  isStageReady?: boolean;
  loadSessionId?: string;
  relationCacheEpoch: number;
  /** Bumped on toggle before Recoil rule graph updates — triggers fill repaint. */
  overlayRulesEpoch?: number;
  relationDataCacheRef: MutableRefObject<
    Map<string, { instances?: unknown[]; error?: RelationQueryError }>
  >;
  relationDataByDedupeRef: MutableRefObject<
    Map<string, { instances?: unknown[]; error?: RelationQueryError }>
  >;
  shapeLinkedRefByShapeKeyRef?: MutableRefObject<Map<
    string,
    { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
  > | null>;
  openRelationCard: (
    assetSpace: string,
    assetExternalId: string,
    relationView: { space: string; externalId: string; version: string } | undefined,
    linkProperty: string,
    ruleGroupName?: string,
    assetName?: string
  ) => void;
  /** @deprecated Prefer onBadgeOutputsBatchReady — per-shape updates trigger React re-renders during paint. */
  onBadgeOutputsReady?: (shapeKey: string, outputs: RuleOutput[]) => void;
  /** Batched report outputs — one Recoil publish per paint chunk instead of per shape. */
  onBadgeOutputsBatchReady?: (updates: ReadonlyMap<string, RuleOutput[]>) => void;
};

function isBadgeDrawingNode(node: Konva.Node): boolean {
  const id = node.id();
  if (id?.startsWith("rbadge_")) return false;
  if (node.name() === "relation-badge-group") return false;
  return true;
}

/** Single pass over drawing nodes — respects Ornate viewport culling visibility flags. */
function partitionBadgeTargets(stage: Konva.Stage | undefined): {
  visible: Konva.Node[];
  offScreen: Konva.Node[];
} {
  const visible: Konva.Node[] = [];
  const offScreen: Konva.Node[] = [];
  if (!stage) return { visible, offScreen };
  stage.find(".drawing").forEach((node) => {
    if (!isBadgeDrawingNode(node)) return;
    if (node.visible()) visible.push(node);
    else offScreen.push(node);
  });
  return { visible, offScreen };
}

/** Fast `.drawing` index walk for visible diagram nodes (badge lookup uses badgeGroupIndexRef). */
function collectVisibleDiagramNodes(stage: Konva.Stage): Konva.Node[] {
  const visibleDiagramNodes: Konva.Node[] = [];
  stage.find(".drawing").forEach((node) => {
    if (!node.visible() || !isBadgeDrawingNode(node)) return;
    visibleDiagramNodes.push(node);
  });
  return visibleDiagramNodes;
}

/** One-time cold-start hydration — populates index from pre-existing badge groups on stage. */
function hydrateBadgeGroupIndexFromStage(
  stage: Konva.Stage,
  badgeGroupIndex: Map<string, Konva.Group>
): void {
  badgeGroupIndex.clear();
  stage.find("Group").forEach((node) => {
    const id = node.id();
    if (typeof id !== "string" || !id.startsWith("rbadge_")) return;
    if (!isLiveRelationBadgeGroup(node)) return;
    badgeGroupIndex.set(id.slice("rbadge_".length), node as Konva.Group);
  });
}

/** Visible badge paint is heavier than off-screen report-only — smaller chunks keep frames <50ms. */
const VISIBLE_BADGE_PAINT_CHUNK = 15;
const OFFSCREEN_REPORT_CHUNK = 25;
/** Defer initial full badge paint on huge canvases — stage.find(".drawing") × N blocks sidebar interaction. */
const LARGE_CANVAS_DRAWING_THRESHOLD = 500;
const DEFERRED_FULL_PAINT_MS = 60_000;
const NAVIGATOR_SECTION_OPEN_EVENT = "navigator-section-open";

/** Skip missing-badge work when every group is off — the main waste case while panning large blueprints. */
function hasEnabledRuleGroups(blueprint: BlueprintDefinition): boolean {
  return (blueprint.ruleGroups ?? []).some((group) => group.enabled !== false);
}

/** One composited redraw after batched badge mutations — avoids per-badge layer.batchDraw(). */
function batchDrawStage(
  stage: Konva.Stage | undefined,
  ornate?: CogniteOrnate | null,
  options?: { sync?: boolean }
): void {
  if (!stage) return;
  const mainLayer =
    ornate?.layers?.main ??
    (stage.children?.find((child) => child.name() === "mainLayer") as Konva.Layer | undefined);
  if (mainLayer) {
    if (options?.sync) {
      mainLayer.draw();
    } else {
      mainLayer.batchDraw();
    }
    return;
  }
  if (options?.sync) {
    stage.draw();
  } else {
    stage.batchDraw();
  }
}

export function RelationBadgeOverlay({
  ornateViewer,
  blueprint,
  isStageReady = false,
  loadSessionId = "",
  relationCacheEpoch,
  overlayRulesEpoch = 0,
  relationDataCacheRef,
  relationDataByDedupeRef,
  shapeLinkedRefByShapeKeyRef,
  openRelationCard,
  onBadgeOutputsReady,
  onBadgeOutputsBatchReady,
}: RelationBadgeOverlayProps) {
  const queryClient = useQueryClient();
  const schedulePaintRef = useRef<() => void>(() => {});
  const paintRafRef = useRef(0);
  const openRelationCardRef = useRef(openRelationCard);
  openRelationCardRef.current = openRelationCard;
  const onBadgeOutputsReadyRef = useRef(onBadgeOutputsReady);
  onBadgeOutputsReadyRef.current = onBadgeOutputsReady;
  const onBadgeOutputsBatchReadyRef = useRef(onBadgeOutputsBatchReady);
  onBadgeOutputsBatchReadyRef.current = onBadgeOutputsBatchReady;
  const pendingBadgeOutputsRef = useRef<Map<string, RuleOutput[]>>(new Map());
  const lastWrittenRef = useRef<Map<string, string>>(new Map());
  const lastDiagramPaintRef = useRef<Map<string, { outputs: RuleOutput[]; ruleFill?: string }>>(
    new Map()
  );
  const paintModeRef = useRef<"full" | "reposition" | "missing">("full");
  const deferredReportPassRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  /** Bumped on cancel — in-flight chunk callbacks bail before scheduling the next pass. */
  const deferredPassRunIdRef = useRef(0);
  /** Distinguish full toggle-off clears from missing-badge chunks — pan must not cancel full paint. */
  const deferredPassKindRef = useRef<"full" | "missing" | null>(null);
  const missingBadgeDebounceRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  /** Ornate viewport culling throttles wheel at 500ms trailing — paint after visibility updates. */
  const MISSING_BADGE_DEBOUNCE_MS = 550;
  const overlayLinkedCacheRef = useRef<{
    blueprintKey: string;
    linkedSet: Set<string>;
    tsSet: Set<string>;
  } | null>(null);
  /** O(1) drawId → badge group — maintained across paint/reposition/destroy. */
  const badgeGroupIndexRef = useRef(new Map<string, Konva.Group>());
  /** Canvas-level click targets — badges use listening:false to skip Konva hit propagation. */
  const badgeClickMetaRef = useRef<RelationBadgeClickMetaIndex>(new Map());
  const panTriggerRef = useRef<string>("unknown");
  /** True after at least one relation badge group exists on stage — skips useless reposition walks. */
  const hasStageBadgesRef = useRef(false);
  /** Deferred badge caching — gives GPU time to free old textures before allocating new ones. */
  const deferredCacheTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const deferredFullPaintTimerRef = useRef<number | undefined>(undefined);
  const DEFERRED_CACHE_DELAY_MS = 300;

  const repositionDiagramBadges = useCallback(() => {
    const ornate = ornateViewer.current;
    const stage = ornate?.stage;
    if (!stage) return;

    const badgeGroupIndex = badgeGroupIndexRef.current;
    if (badgeGroupIndex.size === 0) return;

    const visibleDiagramNodes = collectVisibleDiagramNodes(stage);
    for (const node of visibleDiagramNodes) {
      if (!isAssetAnnotationNode(node)) continue;
      const shapeKeyCandidates = ruleEvalShapeKeyCandidates(node, blueprint?.shapeRuleGroups);
      const shapeKey = shapeKeyCandidates[0] ?? konvaNodeRuleKey(node);
      const drawId = konvaNodeRuleKey(node) || shapeKey;
      const badge = badgeGroupIndex.get(drawId);
      if (!badge) continue;
      repositionRelationBadgeGroup(node, badge, {
        deferBatchDraw: true,
        badgeClickMetaIndex: badgeClickMetaRef.current,
      });
    }
    if (deferredCacheTimerRef.current != null) {
      clearTimeout(deferredCacheTimerRef.current);
      deferredCacheTimerRef.current = null;
    }
    cacheAllBadgeGroups(badgeGroupIndex);
    batchDrawStage(stage, ornate);
  }, [blueprint?.shapeRuleGroups, ornateViewer]);

  const flushPendingBadgeOutputs = useCallback(() => {
    const pending = pendingBadgeOutputsRef.current;
    if (pending.size === 0) return;
    const batch = new Map(pending);
    pending.clear();
    const batchHandler = onBadgeOutputsBatchReadyRef.current;
    if (batchHandler) {
      batchHandler(batch);
    } else {
      for (const [shapeKey, outputs] of batch) {
        onBadgeOutputsReadyRef.current?.(shapeKey, outputs);
      }
    }
  }, []);

  const cancelDeferredReportPass = useCallback(
    (options?: { kinds?: Array<"full" | "missing"> }) => {
      const kinds = options?.kinds;
      const kind = deferredPassKindRef.current;
      if (kinds && kind && !kinds.includes(kind)) {
        return;
      }
      const paintPassWasActive = kind !== null;
      deferredPassKindRef.current = null;
      deferredPassRunIdRef.current += 1;
      if (deferredReportPassRef.current != null) {
        clearTimeout(deferredReportPassRef.current);
        deferredReportPassRef.current = null;
      }
      if (deferredCacheTimerRef.current != null) {
        clearTimeout(deferredCacheTimerRef.current);
        deferredCacheTimerRef.current = null;
      }
      // Avoid React commits mid-chunk when pan cancels an in-flight deferred paint.
      if (!paintPassWasActive) {
        flushPendingBadgeOutputs();
      }
    },
    [flushPendingBadgeOutputs]
  );

  const cancelDeferredReportPassRef = useRef(cancelDeferredReportPass);
  cancelDeferredReportPassRef.current = cancelDeferredReportPass;

  const paintRelationBadges = useCallback(() => {
    const ornate = ornateViewer.current;
    const stage = ornate?.stage;
    const bp = resolveRuleGraphBlueprint(blueprint);
    if (!stage || !bp) return;

    const paintMode = paintModeRef.current;
    paintModeRef.current = "full";

    const bindings = buildPropertyBindingsByGroupId(bp.ruleGroups);
    const blueprintKey = `${bp.externalId ?? bp.id ?? ""}:${loadSessionId}`;
    let linkedSet: Set<string>;
    let tsSet: Set<string>;
    const linkedCacheHit = overlayLinkedCacheRef.current?.blueprintKey === blueprintKey;
    if (linkedCacheHit && overlayLinkedCacheRef.current) {
      linkedSet = overlayLinkedCacheRef.current.linkedSet;
      tsSet = overlayLinkedCacheRef.current.tsSet;
    } else {
      const diagramLinkedSet = linkedShapeKeysForRelationOverlay(bp, stage);
      const assetLinkedSet = linkedShapeKeysFromBlueprintExport(bp);
      linkedSet = new Set([...diagramLinkedSet, ...assetLinkedSet]);
      tsSet = timeseriesShapeKeysFromBlueprint(bp);
      overlayLinkedCacheRef.current = { blueprintKey, linkedSet, tsSet };
    }
    const overlayCacheOptions = {
      linkedShapeKeySet: linkedSet,
      tsShapeKeySet: tsSet,
      stage,
    };

    const rulesEnabled = hasEnabledRuleGroups(bp);
    if (!rulesEnabled) {
      hasStageBadgesRef.current = false;
    }

    const forceClearDiagramBadge = (
      node: Konva.Node,
      shapeKey: string,
      targetStage: Konva.Stage
    ) => {
      lastDiagramPaintRef.current.delete(shapeKey);
      renderRelationBadges(
        node,
        shapeKey,
        undefined,
        targetStage,
        bindings,
        badgeGroupIndexRef.current,
        badgeClickMetaRef.current,
        { forceClear: true, deferBatchDraw: true }
      );
    };

    // Toggle-off: destroy all badges synchronously so pan cannot interrupt a chunked clear.
    if (!rulesEnabled && paintMode === "full") {
      lastDiagramPaintRef.current.clear();
      const cleared = destroyAllRelationBadgeGroupsOnStage(
        stage,
        badgeGroupIndexRef.current,
        badgeClickMetaRef.current
      );
      badgeGroupIndexRef.current.clear();
      badgeClickMetaRef.current.clear();
      if (cleared) {
        batchDrawStage(stage, ornate, { sync: true });
      }
      flushPendingBadgeOutputs();
      return;
    }

    const freshShapeKeysWithCacheEntry = () =>
      shapeKeysWithRelationCacheEntry(relationDataCacheRef.current);

    const hydrateRelationCacheForNode = (
      assetRef: { space: string; externalId: string },
      shapeKeyCandidates: string[]
    ) => {
      for (const groupBindings of bindings.values()) {
        for (const binding of groupBindings) {
          if (
            binding.relationType !== "reverse_direct" ||
            !binding.relationView ||
            !binding.relationLinkProperty
          ) {
            continue;
          }
          for (const candidateKey of shapeKeyCandidates) {
            const cacheKey = `${candidateKey}:${binding.relationView.externalId}`;
            if (relationDataCacheRef.current.has(cacheKey)) continue;
            hydrateRelationRefsFromQueryCache(
              queryClient,
              assetRef,
              binding.relationView,
              binding.relationLinkProperty,
              [cacheKey],
              relationDataCacheRef.current,
              relationDataByDedupeRef.current
            );
          }
        }
      }
    };

    const emitFiredRelationOutputsForReport = (shapeKey: string, firedForReport: RuleOutput[]) => {
      if (shouldEmitBadgeOutputsUpdate(lastWrittenRef.current, shapeKey, firedForReport)) {
        pendingBadgeOutputsRef.current.set(shapeKey, firedForReport);
      }
    };

    const emitAlertOutputsFromCache = (
      shapeKey: string,
      assetRef: { space: string; externalId: string },
      cacheOptions: {
        linkedShapeKeySet: Set<string>;
        tsShapeKeySet: Set<string>;
        stage: Konva.Stage;
        shapeKeyCandidates: string[];
        konvaAssetLinked: boolean;
      }
    ) => {
      const { alertOutputs } = computeRelationOverlayForNode(
        shapeKey,
        bp,
        relationDataCacheRef.current,
        relationDataByDedupeRef.current,
        assetRef,
        cacheOptions
      );
      emitFiredRelationOutputsForReport(shapeKey, alertOutputs);
    };

    const processNodeForReport = (
      node: Konva.Node,
      renderBadges: boolean,
      targetStage: Konva.Stage = stage
    ) => {
      const shapeKeyCandidates = ruleEvalShapeKeyCandidates(node, bp.shapeRuleGroups);
      const shapeKey = shapeKeyCandidates[0] ?? konvaNodeRuleKey(node);
      const isDiagram = isAssetAnnotationNode(node);
      const isFullPaint = paintMode === "full";

      if (isFullPaint && isDiagram && renderBadges) {
        const explicitIds = resolveExplicitRuleGroupIdsForShape(
          bp,
          shapeKey,
          bp.shapeRuleGroups,
          targetStage
        );
        const inLinkedSet = linkedSet.has(shapeKey);
        if (!rulesEnabled && explicitIds.length === 0 && !inLinkedSet) {
          forceClearDiagramBadge(node, shapeKey, targetStage);
          return;
        }
        const drawIdEarly = konvaNodeRuleKey(node) || shapeKey;
        const badgeExistsEarly = relationBadgeLiveForDrawId(
          drawIdEarly,
          badgeGroupIndexRef.current,
          node.getParent()
        );
        const awaitingRelationCache = isAwaitingRelationCacheForShape(
          shapeKey,
          shapeKeyCandidates,
          freshShapeKeysWithCacheEntry(),
          explicitIds,
          linkedSet
        );
        if (awaitingRelationCache && !badgeExistsEarly) {
          const assetRef =
            resolveAssetRefForShapeKeyFromBlueprint(
              bp,
              shapeKey,
              shapeLinkedRefByShapeKeyRef?.current,
              targetStage,
              bp.shapeRuleGroups
            ) ?? resolveAssetRefFromKonvaNode(node, targetStage);
          if (!assetRef) return;
          hydrateRelationCacheForNode(assetRef, shapeKeyCandidates);
          emitAlertOutputsFromCache(shapeKey, assetRef, {
            ...overlayCacheOptions,
            stage: targetStage,
            shapeKeyCandidates,
            konvaAssetLinked: true,
          });
          return;
        }
      }

      const assetRef =
        resolveAssetRefForShapeKeyFromBlueprint(
          bp,
          shapeKey,
          shapeLinkedRefByShapeKeyRef?.current,
          targetStage,
          bp.shapeRuleGroups
        ) ?? resolveAssetRefFromKonvaNode(node, targetStage);
      if (!assetRef) {
        return;
      }

      hydrateRelationCacheForNode(assetRef, shapeKeyCandidates);

      const cacheOptions = {
        ...overlayCacheOptions,
        stage: targetStage,
        shapeKeyCandidates,
        konvaAssetLinked: true,
      };

      if (!isDiagram) {
        // Canvas asset shapes get scalar rule fills from eval→applyRuleOutputToShape.
        // Do not clear fills or destroy badges here — drag repaint was wiping rule colors.
        emitAlertOutputsFromCache(shapeKey, assetRef, cacheOptions);
        return;
      }

      if (!renderBadges) {
        emitAlertOutputsFromCache(shapeKey, assetRef, cacheOptions);
        return;
      }

      const {
        badgeOutputs: outputs,
        fill: overlayFill,
        alertOutputs,
      } = computeRelationOverlayForNode(
        shapeKey,
        bp,
        relationDataCacheRef.current,
        relationDataByDedupeRef.current,
        assetRef,
        cacheOptions
      );

      let ruleFill = overlayFill;

      const cachedPaint = isFullPaint ? undefined : lastDiagramPaintRef.current.get(shapeKey);
      const effectiveOutputs = outputs.length > 0 ? outputs : (cachedPaint?.outputs ?? outputs);
      if (!ruleFill && cachedPaint?.ruleFill) {
        ruleFill = cachedPaint.ruleFill;
      }

      if (isFullPaint && outputs.length === 0) {
        const drawId = konvaNodeRuleKey(node) || shapeKey;
        const badgeOnStage = relationBadgeLiveForDrawId(
          drawId,
          badgeGroupIndexRef.current,
          node.getParent()
        );
        emitFiredRelationOutputsForReport(shapeKey, alertOutputs);
        if (badgeOnStage) {
          lastDiagramPaintRef.current.delete(shapeKey);
          forceClearDiagramBadge(node, shapeKey, targetStage);
          return;
        }
        if (!ruleFill) {
          const explicitIds = resolveExplicitRuleGroupIdsForShape(
            bp,
            shapeKey,
            bp.shapeRuleGroups,
            targetStage
          );
          const awaitingRelationCache = isAwaitingRelationCacheForShape(
            shapeKey,
            shapeKeyCandidates,
            freshShapeKeysWithCacheEntry(),
            explicitIds,
            linkedSet
          );
          if (awaitingRelationCache) {
            return;
          }
          forceClearDiagramBadge(node, shapeKey, targetStage);
        }
        return;
      }

      // Fill colors belong on the speech-bubble badge only — not the annotation rect (S11).
      const outputsWithFill = ruleFill
        ? effectiveOutputs.map((o) => ({ ...o, fill: ruleFill }))
        : effectiveOutputs;

      if (isFullPaint) {
        const cached = lastDiagramPaintRef.current.get(shapeKey);
        const drawId = konvaNodeRuleKey(node) || shapeKey;
        const hasStaleBadge =
          effectiveOutputs.length === 0 &&
          relationBadgeLiveForDrawId(drawId, badgeGroupIndexRef.current, node.getParent());
        if (
          cached &&
          !hasStaleBadge &&
          cached.ruleFill === ruleFill &&
          JSON.stringify(cached.outputs) === JSON.stringify(effectiveOutputs)
        ) {
          emitFiredRelationOutputsForReport(shapeKey, alertOutputs);
          return;
        }
      }

      if (effectiveOutputs.length > 0 || ruleFill) {
        lastDiagramPaintRef.current.set(shapeKey, {
          outputs: effectiveOutputs,
          ruleFill,
        });
      }

      emitFiredRelationOutputsForReport(shapeKey, alertOutputs);
      renderRelationBadges(
        node,
        shapeKey,
        outputsWithFill.length > 0 ? outputsWithFill : undefined,
        targetStage,
        bindings,
        badgeGroupIndexRef.current,
        badgeClickMetaRef.current,
        {
          forceClear: isFullPaint && outputsWithFill.length === 0,
          deferBatchDraw: true,
        }
      );
      if (outputsWithFill.length > 0) {
        hasStageBadgesRef.current = true;
      }
    };

    cancelDeferredReportPass();

    const buildMissingBadgeTargets = () => {
      const badgeGroupIndex = badgeGroupIndexRef.current;
      const visibleDiagramNodes = collectVisibleDiagramNodes(stage);
      const nodesToPaint: Konva.Node[] = [];
      for (const node of visibleDiagramNodes) {
        if (!isAssetAnnotationNode(node)) continue;
        const shapeKeyCandidates = ruleEvalShapeKeyCandidates(node, bp.shapeRuleGroups);
        const shapeKey = shapeKeyCandidates[0] ?? konvaNodeRuleKey(node);
        const drawId = konvaNodeRuleKey(node) || shapeKey;
        if (badgeGroupIndex.has(drawId)) continue;
        if (!linkedSet.has(shapeKey)) {
          const explicitIds = resolveExplicitRuleGroupIdsForShape(
            bp,
            shapeKey,
            bp.shapeRuleGroups,
            stage
          );
          if (explicitIds.length === 0) continue;
        }
        nodesToPaint.push(node);
      }
      return { visibleDiagramNodes, nodesToPaint };
    };

    if (paintMode === "reposition") {
      if (!rulesEnabled) {
        const cleared = destroyAllRelationBadgeGroupsOnStage(
          stage,
          badgeGroupIndexRef.current,
          badgeClickMetaRef.current
        );
        badgeGroupIndexRef.current.clear();
        badgeClickMetaRef.current.clear();
        if (cleared) {
          batchDrawStage(stage, ornate, { sync: true });
        }
        return;
      }
      if (!hasStageBadgesRef.current) {
        return;
      }
      const badgeGroupIndex = badgeGroupIndexRef.current;
      if (badgeGroupIndex.size > 0) {
        const visibleDiagramNodes = collectVisibleDiagramNodes(stage);
        for (const node of visibleDiagramNodes) {
          if (!isAssetAnnotationNode(node)) continue;
          const shapeKeyCandidates = ruleEvalShapeKeyCandidates(node, bp.shapeRuleGroups);
          const shapeKey = shapeKeyCandidates[0] ?? konvaNodeRuleKey(node);
          const drawId = konvaNodeRuleKey(node) || shapeKey;
          const badge = badgeGroupIndex.get(drawId);
          if (!badge) continue;
          repositionRelationBadgeGroup(node, badge, {
            deferBatchDraw: true,
            badgeClickMetaIndex: badgeClickMetaRef.current,
          });
        }
        if (deferredCacheTimerRef.current != null) {
          clearTimeout(deferredCacheTimerRef.current);
          deferredCacheTimerRef.current = null;
        }
        cacheAllBadgeGroups(badgeGroupIndex);
        batchDrawStage(stage, ornate);
      }
      return;
    }

    if (paintMode === "missing") {
      if (!rulesEnabled) return;

      const { nodesToPaint } = buildMissingBadgeTargets();
      if (nodesToPaint.length === 0) {
        return;
      }

      const runId = deferredPassRunIdRef.current;
      deferredPassKindRef.current = "missing";
      let missingIndex = 0;
      const paintMissingChunk = () => {
        if (runId !== deferredPassRunIdRef.current) return;
        const stageNow = ornateViewer.current?.stage;
        if (!stageNow) return;
        const end = Math.min(missingIndex + VISIBLE_BADGE_PAINT_CHUNK, nodesToPaint.length);
        let painted = 0;
        for (; missingIndex < end; missingIndex++) {
          processNodeForReport(nodesToPaint[missingIndex], true, stageNow);
          painted++;
        }
        if (painted > 0) {
          hasStageBadgesRef.current = true;
        }

        if (missingIndex < nodesToPaint.length) {
          if (runId !== deferredPassRunIdRef.current) return;
          deferredReportPassRef.current = setTimeout(paintMissingChunk, 0);
        } else {
          deferredReportPassRef.current = null;
          deferredPassKindRef.current = null;
          if (nodesToPaint.length > 0) {
            batchDrawStage(stageNow, ornateViewer.current);
          }
          flushPendingBadgeOutputs();
          if (nodesToPaint.length > 0) {
            if (deferredCacheTimerRef.current != null) {
              clearTimeout(deferredCacheTimerRef.current);
            }
            deferredCacheTimerRef.current = setTimeout(() => {
              deferredCacheTimerRef.current = null;
              const currentStage = ornateViewer.current?.stage;
              if (!currentStage) return;
              cacheAllBadgeGroups(badgeGroupIndexRef.current);
              batchDrawStage(currentStage, ornateViewer.current);
            }, DEFERRED_CACHE_DELAY_MS);
          }
        }
      };
      deferredReportPassRef.current = setTimeout(paintMissingChunk, 0);
      return;
    }

    const { visible: visibleNodes, offScreen: offScreenNodes } = partitionBadgeTargets(stage);
    if (visibleNodes.length === 0 && offScreenNodes.length === 0) return;

    const runId = deferredPassRunIdRef.current;
    deferredPassKindRef.current = "full";
    let visibleIndex = 0;
    let offScreenIndex = 0;
    const paintNextChunk = () => {
      if (runId !== deferredPassRunIdRef.current) return;
      const stageNow = ornateViewer.current?.stage;
      if (!stageNow) return;

      if (visibleIndex < visibleNodes.length) {
        const end = Math.min(visibleIndex + VISIBLE_BADGE_PAINT_CHUNK, visibleNodes.length);
        for (; visibleIndex < end; visibleIndex++) {
          processNodeForReport(visibleNodes[visibleIndex], true, stageNow);
        }
      } else if (offScreenIndex < offScreenNodes.length) {
        const end = Math.min(offScreenIndex + OFFSCREEN_REPORT_CHUNK, offScreenNodes.length);
        for (; offScreenIndex < end; offScreenIndex++) {
          processNodeForReport(offScreenNodes[offScreenIndex], false, stageNow);
        }
      }

      const moreWork = visibleIndex < visibleNodes.length || offScreenIndex < offScreenNodes.length;
      if (moreWork) {
        if (runId !== deferredPassRunIdRef.current) return;
        deferredReportPassRef.current = setTimeout(paintNextChunk, 0);
      } else {
        deferredReportPassRef.current = null;
        deferredPassKindRef.current = null;
        batchDrawStage(stageNow, ornateViewer.current);
        flushPendingBadgeOutputs();
        // Defer GPU texture allocation so the GPU process can reclaim old cache
        // textures before new ones are allocated — prevents memory accumulation
        // during rapid toggle cycles that crashes the renderer.
        if (deferredCacheTimerRef.current != null) {
          clearTimeout(deferredCacheTimerRef.current);
        }
        deferredCacheTimerRef.current = setTimeout(() => {
          deferredCacheTimerRef.current = null;
          const currentStage = ornateViewer.current?.stage;
          if (!currentStage) return;
          cacheAllBadgeGroups(badgeGroupIndexRef.current);
          batchDrawStage(currentStage, ornateViewer.current);
        }, DEFERRED_CACHE_DELAY_MS);
        // Full paint walks visible before off-screen report — off-screen pass hydrates relation
        // cache after visible nodes were skipped as awaitingRelationCache. Repaint viewport.
        if (rulesEnabled && !hasStageBadgesRef.current) {
          if (runId !== deferredPassRunIdRef.current) return;
          deferredReportPassRef.current = setTimeout(() => {
            if (runId !== deferredPassRunIdRef.current) return;
            deferredReportPassRef.current = null;
            panTriggerRef.current = "post-full-cache-warm";
            paintModeRef.current = "missing";
            schedulePaintRef.current();
          }, 0);
        }
      }
    };
    deferredReportPassRef.current = setTimeout(paintNextChunk, 0);
  }, [
    blueprint,
    ornateViewer,
    queryClient,
    loadSessionId,
    relationCacheEpoch,
    overlayRulesEpoch,
    relationDataByDedupeRef,
    relationDataCacheRef,
    repositionDiagramBadges,
    flushPendingBadgeOutputs,
    cancelDeferredReportPass,
  ]);

  schedulePaintRef.current = paintRelationBadges;

  const scheduleFullPaint = useCallback(() => {
    cancelAnimationFrame(paintRafRef.current);
    if (missingBadgeDebounceRef.current != null) {
      clearTimeout(missingBadgeDebounceRef.current);
      missingBadgeDebounceRef.current = null;
    }
    cancelDeferredReportPassRef.current();
    const stage = ornateViewer.current?.stage;
    const shouldDeferInitialFullPaint =
      stage &&
      !hasStageBadgesRef.current &&
      !pendingToggleOnlyRef.current &&
      stage.find(".drawing").length > LARGE_CANVAS_DRAWING_THRESHOLD;
    if (shouldDeferInitialFullPaint) {
      if (deferredFullPaintTimerRef.current === undefined) {
        deferredFullPaintTimerRef.current = window.setTimeout(() => {
          deferredFullPaintTimerRef.current = undefined;
          panTriggerRef.current = "deferred-large-canvas";
          paintModeRef.current = "full";
          schedulePaintRef.current();
        }, DEFERRED_FULL_PAINT_MS);
      }
      return;
    }
    panTriggerRef.current = "rule-toggle-or-load";
    paintModeRef.current = "full";
    schedulePaintRef.current();
  }, [ornateViewer]);

  /** Viewport-only badge creation — used when relation cache warms after rule toggle. */
  const scheduleVisibleMissingRepaint = useCallback((trigger: string) => {
    if (paintModeRef.current === "full") return;
    const stage = ornateViewer.current?.stage;
    if (
      stage &&
      !hasStageBadgesRef.current &&
      stage.find(".drawing").length > LARGE_CANVAS_DRAWING_THRESHOLD
    ) {
      return;
    }
    cancelAnimationFrame(paintRafRef.current);
    cancelDeferredReportPassRef.current();
    panTriggerRef.current = trigger;
    paintModeRef.current = "missing";
    schedulePaintRef.current();
  }, []);

  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const sync = () => scheduleFullPaint();
    ornate.stage.on(ornate.SAVE_EVENT, sync);
    return () => {
      ornate.stage.off(ornate.SAVE_EVENT, sync);
    };
  }, [ornateViewer, scheduleFullPaint]);

  useEffect(() => {
    const onNavigatorSectionOpen = () => {
      cancelDeferredReportPassRef.current();
      if (deferredFullPaintTimerRef.current !== undefined) {
        window.clearTimeout(deferredFullPaintTimerRef.current);
        deferredFullPaintTimerRef.current = undefined;
      }
      if (missingBadgeDebounceRef.current != null) {
        clearTimeout(missingBadgeDebounceRef.current);
        missingBadgeDebounceRef.current = null;
      }
      cancelAnimationFrame(paintRafRef.current);
    };
    document.addEventListener(NAVIGATOR_SECTION_OPEN_EVENT, onNavigatorSectionOpen);
    return () => document.removeEventListener(NAVIGATOR_SECTION_OPEN_EVENT, onNavigatorSectionOpen);
  }, []);

  // Repaint on canvas pan/zoom/drag — same pattern as TimeSeriesShapeOverlay.
  // FILE_URL diagram drags go through the transformer (not stage dragmove), so listen to both.
  // During active drag, reposition existing badges only (no destroy/rebuild).
  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const stage = ornate.stage;
    const transformer = ornate.transformer;

    let raf = 0;
    const schedulePaint = () => {
      cancelAnimationFrame(raf);
      raf = requestAnimationFrame(() => schedulePaintRef.current());
      paintRafRef.current = raf;
    };
    const scheduleMissingAfterCull = () => {
      if (missingBadgeDebounceRef.current != null) {
        clearTimeout(missingBadgeDebounceRef.current);
      }
      missingBadgeDebounceRef.current = setTimeout(() => {
        missingBadgeDebounceRef.current = null;
        panTriggerRef.current = "missing-debounce";
        paintModeRef.current = "missing";
        schedulePaint();
      }, MISSING_BADGE_DEBOUNCE_MS);
    };
    const scheduleReposition = (trigger: string) => () => {
      cancelDeferredReportPassRef.current();
      panTriggerRef.current = trigger;
      paintModeRef.current = "reposition";
      schedulePaint();
      scheduleMissingAfterCull();
    };
    // Pan/zoom moves the stage transform — badge groups are siblings of shapes under
    // the same parent, so they move with the canvas for free. Only schedule missing-badge
    // fill after culling updates visibility (debounced); skip reposition rAF entirely.
    const scheduleMissingOnly = () => {
      cancelDeferredReportPassRef.current({ kinds: ["missing"] });
      scheduleMissingAfterCull();
    };
    const scheduleFull = (trigger: string) => () => {
      cancelDeferredReportPassRef.current();
      if (missingBadgeDebounceRef.current != null) {
        clearTimeout(missingBadgeDebounceRef.current);
        missingBadgeDebounceRef.current = null;
      }
      panTriggerRef.current = trigger;
      paintModeRef.current = "full";
      schedulePaint();
    };
    const scheduleMissingAfterZoom = () => {
      cancelDeferredReportPassRef.current();
      panTriggerRef.current = "zoomed";
      paintModeRef.current = "missing";
      schedulePaint();
    };

    const onWheel = scheduleMissingOnly;
    const onDragmove = scheduleMissingOnly;
    const onDragend = scheduleFull("dragend");
    const onScaleXChange = scheduleMissingOnly;
    const onScaleYChange = scheduleMissingOnly;
    const onTransformerDragmove = scheduleReposition("transformer-dragmove");
    const onTransformerTransform = scheduleReposition("transformer-transform");
    const onTransformerDragend = scheduleFull("transformer-dragend");
    const onTransformerTransformend = scheduleFull("transformer-transformend");

    stage.on("wheel", onWheel);
    stage.on("dragmove", onDragmove);
    stage.on("dragend", onDragend);
    stage.on("scaleXChange", onScaleXChange);
    stage.on("scaleYChange", onScaleYChange);
    stage.on("zoomed", scheduleMissingAfterZoom);
    transformer.on("dragmove", onTransformerDragmove);
    transformer.on("transform", onTransformerTransform);
    transformer.on("dragend", onTransformerDragend);
    transformer.on("transformend", onTransformerTransformend);

    return () => {
      cancelAnimationFrame(raf);
      if (missingBadgeDebounceRef.current != null) {
        clearTimeout(missingBadgeDebounceRef.current);
        missingBadgeDebounceRef.current = null;
      }
      stage.off("wheel", onWheel);
      stage.off("dragmove", onDragmove);
      stage.off("dragend", onDragend);
      stage.off("scaleXChange", onScaleXChange);
      stage.off("scaleYChange", onScaleYChange);
      stage.off("zoomed", scheduleMissingAfterZoom);
      transformer.off("dragmove", onTransformerDragmove);
      transformer.off("transform", onTransformerTransform);
      transformer.off("dragend", onTransformerDragend);
      transformer.off("transformend", onTransformerTransformend);
    };
  }, [ornateViewer]);

  // Phase F: canvas-level badge click + cursor — badge groups use listening:false.
  useEffect(() => {
    if (!isStageReady) return;
    const ornate = ornateViewer.current;
    const stage = ornate?.stage;
    if (!stage) return;

    const container = stage.container();
    let cursorRaf = 0;
    let cursorOverBadge = false;

    const updateCursor = () => {
      cursorRaf = 0;
      const over = isPointerOverRelationBadge(stage, badgeClickMetaRef.current);
      if (over === cursorOverBadge) return;
      cursorOverBadge = over;
      container.style.cursor = over ? "pointer" : "";
    };

    const onPointerMove = () => {
      if (!cursorRaf) {
        cursorRaf = requestAnimationFrame(updateCursor);
      }
    };

    const onPointerDown = (e: Konva.KonvaEventObject<PointerEvent>) => {
      const hit = hitTestRelationBadgeClick(stage, badgeClickMetaRef.current);
      if (!hit) return;
      const { meta, target } = hit;
      e.cancelBubble = true;
      e.evt.preventDefault();
      e.evt.stopPropagation();
      openRelationCardRef.current(
        meta.assetSpace,
        meta.assetExternalId,
        target.relationView,
        target.linkProperty,
        undefined,
        meta.assetName
      );
    };

    const onPointerLeave = () => {
      if (cursorOverBadge) {
        cursorOverBadge = false;
        container.style.cursor = "";
      }
    };

    stage.on("pointerdown", onPointerDown);
    stage.on("mousemove", onPointerMove);
    stage.on("mouseleave", onPointerLeave);

    return () => {
      if (cursorRaf) cancelAnimationFrame(cursorRaf);
      stage.off("pointerdown", onPointerDown);
      stage.off("mousemove", onPointerMove);
      stage.off("mouseleave", onPointerLeave);
      container.style.cursor = "";
    };
  }, [isStageReady, ornateViewer]);

  // Paint immediately on toggle — do not wait for Recoil blueprint or DMS refetch.
  useEffect(() => {
    const onRuleStateScheduled = () => {
      scheduleFullPaint();
    };
    document.addEventListener(SCHEDULE_RULE_STATE_EVAL_EVENT, onRuleStateScheduled);
    return () => document.removeEventListener(SCHEDULE_RULE_STATE_EVAL_EVENT, onRuleStateScheduled);
  }, [scheduleFullPaint]);

  useEffect(() => {
    return () => {
      cancelDeferredReportPassRef.current();
      if (missingBadgeDebounceRef.current != null) {
        clearTimeout(missingBadgeDebounceRef.current);
        missingBadgeDebounceRef.current = null;
      }
      if (deferredCacheTimerRef.current != null) {
        clearTimeout(deferredCacheTimerRef.current);
        deferredCacheTimerRef.current = null;
      }
    };
  }, []);

  useEffect(() => {
    if (!isStageReady || !loadSessionId) return;
    const stage = ornateViewer.current?.stage;
    lastDiagramPaintRef.current.clear();
    if (stage) {
      hydrateBadgeGroupIndexFromStage(stage, badgeGroupIndexRef.current);
      badgeClickMetaRef.current.clear();
      hasStageBadgesRef.current = badgeGroupIndexRef.current.size > 0;
    } else {
      badgeGroupIndexRef.current.clear();
      badgeClickMetaRef.current.clear();
      hasStageBadgesRef.current = false;
    }
    scheduleFullPaint();
  }, [
    isStageReady,
    loadSessionId,
    overlayRulesEpoch,
    blueprint?.externalId,
    blueprint?.id,
    scheduleFullPaint,
  ]);

  // Relation prefetch completes → repaint visible viewport (full paint may have skipped awaiting cache).
  useEffect(() => {
    if (!isStageReady || !loadSessionId || relationCacheEpoch === 0) return;
    scheduleVisibleMissingRepaint("relation-cache-epoch");
  }, [relationCacheEpoch, isStageReady, loadSessionId, scheduleVisibleMissingRepaint]);

  return null;
}
