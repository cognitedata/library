import { useTimeSeriesLatestReadings } from "@/Blueprint/hooks/useQuery/timeSeriesLatestCache";
import { useUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";
import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import {
  applyTsRuleTintKonvaAttrs,
  paintTsShapeUnderRuleTint,
  repositionTsRuleTintOverlay,
  syncTsRuleTintOverlay,
} from "@/Blueprint/utils/canvas-rule-apply";
import { TS_RULE_TINT_ID_PREFIX } from "@/Blueprint/utils/ephemeral-canvas-shapes";
import { isActiveRuleFill, pickTsFirstAppliedRuleOutput } from "@/Blueprint/utils/rule-thresholds";
import { tagShowsUnit } from "@/Blueprint/utils/tag-unit";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { CogniteOrnate } from "@/ornate";
import { placeDecorationAboveHost } from "@/ornate/arrange/arrange";
import { setTextFramePaint } from "@/ornate/shapes/text/text-frame";
import { type InstanceRef, instanceKey } from "@/utils/cdf/data-sources/read-values";
import { resolveUnitLabel } from "@/utils/cdf/unit-label";
import Konva from "konva";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { MutableRefObject } from "react";
import {
  MAX_OVERLAY_FONT_SIZE,
  MIN_OVERLAY_FONT_SIZE,
  OVERLAY_FONT_FAMILY,
  OVERLAY_ID_PREFIX,
  buildLabelCandidates,
  collectBindings,
  countUniqueTimeseriesOnStage,
  fitLabelToWidth,
  latestPipelineStateFromQuery,
} from "./timeseries-overlay.lib";

/** A chip's series: its saved space, else the configured time series view's space. */
function seriesRefOf(
  externalId: string,
  space: string | undefined,
  defaultSpace: string
): InstanceRef {
  return { externalId, space: space?.trim() || defaultSpace };
}

export { buildLabelCandidates } from "./timeseries-overlay.lib";

export type TimeSeriesShapeOverlayProps = {
  ornateViewer: MutableRefObject<CogniteOrnate | undefined>;
  blueprint?: BlueprintDefinition;
  /** When set, first sync TS bindings; when true and stage is stable, report pipeline settled. */
  isStageReadyForTs?: boolean;
  loadSessionId?: string;
  /** Fires once per loadSessionId when no TS on canvas, or when latest values query finished. */
  onTsPipelineSettled?: () => void;
  /**
   * The rule evaluation's outputs for a shape. The tint is the evaluation's result, so a chip is
   * coloured by the same rules, values and scope as everything else.
   */
  ruleOutputsFor?: (shapeId: string) => RuleOutput[] | undefined;
};

export function TimeSeriesShapeOverlay({
  ornateViewer,
  blueprint,
  isStageReadyForTs = false,
  loadSessionId = "",
  onTsPipelineSettled,
  ruleOutputsFor,
}: TimeSeriesShapeOverlayProps) {
  const [tsBindings, setTsBindings] = useState<Array<{ externalId: string; space?: string }>>([]);
  /** Set by the paint effect — invoked after explode/z-order changes so value text stays above TS rects. */
  const schedulePaintRef = useRef<() => void>(() => {});

  const syncTsBindingsFromStage = useCallback(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const seen = new Map<string, { externalId: string; space?: string }>();
    for (const b of collectBindings(ornate.stage)) {
      const key = `${b.space ?? ""}\u0000${b.externalId}`;
      if (!seen.has(key)) seen.set(key, { externalId: b.externalId, space: b.space });
    }
    setTsBindings((prev) => {
      const next = [...seen.values()];
      if (
        prev.length === next.length &&
        prev.every((p, i) => p.externalId === next[i]?.externalId && p.space === next[i]?.space)
      ) {
        return prev;
      }
      return next;
    });
    schedulePaintRef.current();
  }, [ornateViewer]);

  // Update bindings on SAVE_EVENT and when the canvas becomes ready for a load session.
  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    syncTsBindingsFromStage();
    ornate.stage.on(ornate.SAVE_EVENT, syncTsBindingsFromStage);
    return () => {
      ornate.stage.off(ornate.SAVE_EVENT, syncTsBindingsFromStage);
    };
  }, [ornateViewer, syncTsBindingsFromStage]);

  useEffect(() => {
    if (!isStageReadyForTs || !loadSessionId) return;
    syncTsBindingsFromStage();
  }, [isStageReadyForTs, loadSessionId, syncTsBindingsFromStage]);

  const tsSettledForSessionRef = useRef<string | null>(null);
  useEffect(() => {
    tsSettledForSessionRef.current = null;
  }, [loadSessionId]);

  const { config } = useAppConfig();
  const tsView = useMemo(() => resolvedAppView(config, "Time Series"), [config]);
  const tsViewSpaceRef = useRef(tsView.space);
  tsViewSpaceRef.current = tsView.space;
  const seriesRefs = useMemo(
    () => tsBindings.map((b) => seriesRefOf(b.externalId, b.space, tsView.space)),
    [tsBindings, tsView.space]
  );
  // The shared per-series cache: the card, Inspector and rule evaluation read the same entries.
  const latest = useTimeSeriesLatestReadings(seriesRefs, tsView);
  const latestPipelineState = latestPipelineStateFromQuery({
    isPending: latest.status === "pending",
    isSuccess: latest.status === "success",
    isError: latest.status === "error",
  });
  const latestRef = useRef(latest.readings);
  latestRef.current = latest.readings;
  const ruleOutputsForRef = useRef(ruleOutputsFor);
  ruleOutputsForRef.current = ruleOutputsFor;
  const unitCatalog = useUnitCatalog();
  const unitCatalogRef = useRef(unitCatalog);
  unitCatalogRef.current = unitCatalog;
  const blueprintRef = useRef(blueprint);
  blueprintRef.current = blueprint;

  useEffect(() => {
    if (!onTsPipelineSettled) return;
    if (!isStageReadyForTs || !loadSessionId) return;
    if (tsSettledForSessionRef.current === loadSessionId) return;
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const n = countUniqueTimeseriesOnStage(ornate.stage);
    if (n === 0) {
      onTsPipelineSettled();
      tsSettledForSessionRef.current = loadSessionId;
      return;
    }
    if (
      tsBindings.length > 0 &&
      (latestPipelineState === "success" || latestPipelineState === "error")
    ) {
      onTsPipelineSettled();
      tsSettledForSessionRef.current = loadSessionId;
    }
  }, [
    isStageReadyForTs,
    loadSessionId,
    onTsPipelineSettled,
    ornateViewer,
    tsBindings.length,
    latestPipelineState,
  ]);

  // Repaint on canvas pan/zoom/drag and FILE_URL transformer drags — mirror RelationBadgeOverlay.
  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const stage = ornate.stage;
    const transformer = ornate.transformer;

    const onStageWheel = () => schedulePaintRef.current();
    const onStageDrag = () => schedulePaintRef.current();
    const onTransformerDrag = () => schedulePaintRef.current();

    stage.on("wheel", onStageWheel);
    stage.on("dragmove", onStageDrag);
    stage.on("dragend", onStageDrag);
    stage.on("scaleXChange", onStageWheel);
    stage.on("scaleYChange", onStageWheel);
    transformer.on("dragmove", onTransformerDrag);
    transformer.on("transform", onTransformerDrag);
    transformer.on("dragend", onTransformerDrag);
    transformer.on("transformend", onTransformerDrag);

    return () => {
      stage.off("wheel", onStageWheel);
      stage.off("dragmove", onStageDrag);
      stage.off("dragend", onStageDrag);
      stage.off("scaleXChange", onStageWheel);
      stage.off("scaleYChange", onStageWheel);
      transformer.off("dragmove", onTransformerDrag);
      transformer.off("transform", onTransformerDrag);
      transformer.off("dragend", onTransformerDrag);
      transformer.off("transformend", onTransformerDrag);
    };
  }, [ornateViewer]);

  // Paint effect: dep [ornateViewer, tsBindings]. Defines paint logic and schedules initial run.
  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const stage = ornate.stage;
    // Place text in the MAIN layer so it shares the same coordinate space
    // as the shapes (stage transform applies equally to both).
    const layer = ornate.layers.main;

    let raf = 0;
    const schedulePaint = () => {
      cancelAnimationFrame(raf);
      raf = requestAnimationFrame(() => paint());
    };
    schedulePaintRef.current = schedulePaint;

    const paint = () => {
      const latestMap = latestRef.current;

      // Single O(N) pass builds both bindings list and shape index.
      const bindings: Array<{
        shapeId: string;
        externalId: string;
        space?: string;
        unit?: string;
        pageNumber?: unknown;
        parentFileId?: string;
      }> = [];
      const shapeIndex = new Map<string, Konva.Node>();
      stage.find(".drawing").forEach((node: Konva.Node) => {
        const id = node.id();
        if (id) shapeIndex.set(id, node);
        const ext = node.attrs?.coreTimeseriesExternalId;
        if (ext && typeof ext === "string") {
          bindings.push({
            shapeId: id,
            externalId: ext,
            space:
              typeof node.attrs?.coreTimeseriesSpace === "string"
                ? node.attrs.coreTimeseriesSpace
                : undefined,
            unit:
              typeof node.attrs?.coreTimeseriesUnit === "string"
                ? node.attrs.coreTimeseriesUnit
                : undefined,
            pageNumber: node.attrs?.pageNumber,
            parentFileId:
              typeof node.attrs?.parentFileId === "string" ? node.attrs.parentFileId : undefined,
          });
        }
      });

      // Pre-build file group index from top-level main layer children — O(M) where M << N.
      // Replace: const fileGroup = stage.findOne(`#${parentFileId}`); per-shape = K × O(N)
      const fileGroupIndex = new Map<string, Konva.Node>();
      ornate.layers.main.getChildren().forEach((node) => {
        const id = node.id();
        if (id) fileGroupIndex.set(id, node);
      });

      const seen = new Set<string>();
      for (const { shapeId, externalId, space, unit, pageNumber, parentFileId } of bindings) {
        const source = shapeIndex.get(shapeId);
        if (!source || !source.visible()) continue;

        const shapeBounds = source.getClientRect({ relativeTo: layer, skipShadow: true });

        // Page-number filtering: skip overlays for shapes on non-current PDF pages.
        if (pageNumber !== undefined && pageNumber !== null && parentFileId) {
          const fileGroup = fileGroupIndex.get(parentFileId);
          const currentPage = fileGroup?.attrs?.PDFCurrentPage;
          const want = Number(pageNumber);
          const cur =
            currentPage === undefined || currentPage === null ? Number.NaN : Number(currentPage);
          if (!Number.isNaN(want) && !Number.isNaN(cur) && cur !== want) {
            // Shape is on a different page — destroy any existing overlay and skip.
            const existingOverlay = layer.findOne(`#${OVERLAY_ID_PREFIX}${shapeId}`);
            existingOverlay?.destroy();
            layer.findOne(`#${TS_RULE_TINT_ID_PREFIX}${shapeId}`)?.destroy();
            continue;
          }
        }

        const overlayId = `${OVERLAY_ID_PREFIX}${shapeId}`;
        seen.add(overlayId);
        const latest = latestMap.get(
          instanceKey(seriesRefOf(externalId, space, tsViewSpaceRef.current))
        );

        if (isTimeSeriesChip(source.attrs)) {
          let textNode = layer.findOne(`#${overlayId}`) as Konva.Text | undefined;
          if (!textNode) {
            textNode = new Konva.Text({
              id: overlayId,
              listening: false,
              preventSerialize: true,
              // Decoration: directly above its host box (and its rule tint), not the layer top.
              decorationOf: source.id(),
              decorationRank: 1,
              unselectable: true,
              fill: "#FFFFFF",
              fontFamily: OVERLAY_FONT_FAMILY,
              fontStyle: "bold",
              verticalAlign: "middle",
              align: "center",
            });
            layer.add(textNode);
          }

          // Use layer-space bounds (FILE_URL diagram drags move parent groups, not local x/y).
          const x = shapeBounds.x;
          const y = shapeBounds.y;
          const w = shapeBounds.width;
          const h = shapeBounds.height;

          const textWidth = Math.max(8, w - 4);
          const maxFontSize = Math.min(MAX_OVERLAY_FONT_SIZE, h * 0.45);
          const unitLabel = tagShowsUnit(source.attrs)
            ? resolveUnitLabel(
                {
                  unitExternalId: latest?.unitExternalId,
                  unit: latest?.unit,
                  savedUnit: unit,
                },
                unitCatalogRef.current
              )
            : undefined;

          const { text, fontSize } = fitLabelToWidth(
            textNode,
            buildLabelCandidates(latest, unitLabel),
            textWidth,
            maxFontSize,
            MIN_OVERLAY_FONT_SIZE
          );

          textNode.setAttrs({
            x: x + 2,
            y: y,
            width: textWidth,
            height: h,
            fontSize,
            text,
            wrap: "none",
            ellipsis: false,
          });
          // Keep the value text directly above its box (and the rule tint that sits on the box).
          placeDecorationAboveHost(textNode, source);
        } else {
          // A drawing linked to a time series shows the rule tint, never the value.
          layer.findOne(`#${overlayId}`)?.destroy();
        }

        // The tint is the rule evaluation's result for this shape (the card reads the same one).
        const bp = blueprintRef.current;
        if (bp) {
          const ruleFill = pickTsFirstAppliedRuleOutput(
            bp,
            shapeId,
            externalId,
            ruleOutputsForRef.current?.(shapeId)
          )?.fill;
          const hasRuleTint = isActiveRuleFill(ruleFill);
          if (source.attrs.type === "TEXT" && source.attrs.manualLink === "timeseries") {
            setTextFramePaint(
              source,
              hasRuleTint ? applyTsRuleTintKonvaAttrs(ruleFill) : undefined
            );
            continue;
          }
          syncTsRuleTintOverlay(source, shapeId, hasRuleTint ? ruleFill : undefined);
          paintTsShapeUnderRuleTint(source, hasRuleTint);
        } else {
          // Rule tint is a layer sibling — cascade moves the base rect, not the tint overlay.
          repositionTsRuleTintOverlay(source, shapeId);
        }
      }

      // Remove stale overlays
      layer
        .find((node: Konva.Node) => {
          const id = node.id();
          return typeof id === "string" && id.startsWith(OVERLAY_ID_PREFIX);
        })
        .forEach((node: Konva.Node) => {
          if (!seen.has(node.id())) {
            node.destroy();
          }
        });

      // Rule tints are layer siblings of their shape: drop those whose shape is gone, hidden,
      // unbound or on another page (only shapes that reached the sync above keep a tint).
      layer
        .find((node: Konva.Node) => {
          const id = node.id();
          return typeof id === "string" && id.startsWith(TS_RULE_TINT_ID_PREFIX);
        })
        .forEach((node: Konva.Node) => {
          const shapeKey = node.id().slice(TS_RULE_TINT_ID_PREFIX.length);
          if (!seen.has(`${OVERLAY_ID_PREFIX}${shapeKey}`)) {
            node.destroy();
          }
        });

      layer.batchDraw();
    };

    schedulePaint();

    return () => {
      schedulePaintRef.current = () => {};
      cancelAnimationFrame(raf);
      layer
        .find((node: Konva.Node) => {
          const id = node.id();
          return typeof id === "string" && id.startsWith(OVERLAY_ID_PREFIX);
        })
        .forEach((node: Konva.Node) => node.destroy());
      layer.batchDraw();
    };
  }, [ornateViewer, blueprint]);

  useEffect(() => {
    latestRef.current = latest.readings;
    schedulePaintRef.current();
  }, [latest.readings, blueprint, ruleOutputsFor]);

  useEffect(() => {
    schedulePaintRef.current();
  }, [unitCatalog]);

  return null;
}
