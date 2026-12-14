import type { RuleOutput } from "@/Blueprint/typings";
import { isDefaultAnnotationMarkerFill } from "@/Blueprint/utils/annotation-canvas";
import {
  ANNOTATION_DEFAULT_FILL,
  fillWithoutSelectionWash,
  isStrokeOnlyDrawing,
  isTimeSeriesChip,
  linkedDrawingKind,
  selectionWashFor,
} from "@/Blueprint/utils/annotation-targets";
import {
  applyRuleFillForCanvas,
  applyRuleStrokeForCanvas,
  canvasKonvaPaintRulesForShape,
  outlineIgnoringTint,
  tsRuleTintOverlayId,
} from "@/Blueprint/utils/canvas-rule-apply";
import { isActiveRuleFill, pickCanvasWinningRuleOutput } from "@/Blueprint/utils/rule-thresholds";
import type { OrnateExport, OrnateShapeObject } from "@/ornate";
import { DIAGRAM_ANNOTATION_SELECTED_ATTR } from "@/ornate/runtime-attrs";
import { setTextFramePaint } from "@/ornate/shapes/text/text-frame";
import { lookNameOf } from "@/ornate/utils/shape-look";
import type Konva from "konva";

export const RULE_OUTPUT_KONVA_ATTR_KEYS = [
  "fill",
  "stroke",
  "strokeWidth",
  "opacity",
  "colorScale",
  "colorDomain",
  "gradientMin",
  "gradientMax",
] as const;

export function pickRuleOutputKonvaAttrs(
  rule: Record<string, unknown>
): Partial<Record<(typeof RULE_OUTPUT_KONVA_ATTR_KEYS)[number], unknown>> {
  const out: Partial<Record<(typeof RULE_OUTPUT_KONVA_ATTR_KEYS)[number], unknown>> = {};
  for (const key of RULE_OUTPUT_KONVA_ATTR_KEYS) {
    if (key in rule && rule[key] !== undefined) {
      out[key] = rule[key];
    }
  }
  return out;
}

/** Time series that have a chip on the canvas (drawings linked to one do not count). */
export function collectTimeseriesIdsFromOrnateExport(nodes: OrnateExport | undefined): Set<string> {
  const out = new Set<string>();
  const walk = (list: OrnateShapeObject[] | undefined) => {
    if (!list) return;
    for (const n of list) {
      const ext = n.attrs?.coreTimeseriesExternalId as string | undefined;
      if (ext && isTimeSeriesChip(n.attrs)) out.add(String(ext));
      if (n.children?.length) walk(n.children);
    }
  };
  walk(nodes);
  return out;
}

export function isTimeSeriesTagShape(shape: Konva.Node): boolean {
  const id = shape.attrs?.coreTimeseriesExternalId;
  return id != null && String(id).trim() !== "";
}

export const VIEWPORT_BUFFER = 0.15;

export type ViewportBounds = { vL: number; vT: number; vR: number; vB: number };

export function getViewportBounds(stage: Konva.Stage): ViewportBounds {
  const scale = stage.scaleX();
  const sx = stage.x();
  const sy = stage.y();
  const vw = stage.width() / scale;
  const vh = stage.height() / scale;
  const vx = -sx / scale;
  const vy = -sy / scale;
  return {
    vL: vx - vw * VIEWPORT_BUFFER,
    vT: vy - vh * VIEWPORT_BUFFER,
    vR: vx + vw * (1 + VIEWPORT_BUFFER),
    vB: vy + vh * (1 + VIEWPORT_BUFFER),
  };
}

export function rectIntersectsViewport(
  x: number,
  y: number,
  width: number,
  height: number,
  bounds: ViewportBounds
): boolean {
  return x < bounds.vR && x + width > bounds.vL && y < bounds.vB && y + height > bounds.vT;
}

/** Returns shape bounding rect in world (layer) coordinates to match getViewportBounds output. */
export function isShapeInViewport(
  node: Konva.Node,
  _stage: Konva.Stage,
  bounds: ViewportBounds
): boolean {
  const layer = node.getLayer();
  const r = node.getClientRect({ relativeTo: layer ?? undefined, skipShadow: true });
  return rectIntersectsViewport(r.x, r.y, r.width, r.height, bounds);
}

/** True when a shape still carries rule paint and must be reset to base on an empty output pass. */
export function shapeNeedsRuleClearReset(
  shape: Konva.Node,
  shapeKey: string,
  baseStyle: Record<string, unknown>,
  isTsShape: boolean
): boolean {
  if (isTsShape) {
    if (shape.opacity() !== 1) return true;
    const tint = shape.getLayer()?.findOne(`#${tsRuleTintOverlayId(shapeKey)}`);
    if (tint) return true;
  }

  if (isStrokeOnlyDrawing(shape.attrs)) {
    return shape.attrs.stroke !== baseStyle.stroke;
  }

  const currentFill = shape.attrs.fill ?? shape.getAttr("fill");
  if (isDefaultAnnotationMarkerFill(currentFill)) {
    return false;
  }

  const baseFill = baseStyle.fill;
  return currentFill !== baseFill;
}

/** Pan/zoom passes paint what came into view; they carry the same outputs as the last evaluation. */
export function isViewportPaintPass(runPassSource: string | undefined): boolean {
  return runPassSource?.startsWith("viewport-") === true;
}

export type CanvasPassPlan = {
  changedOutputs: Record<string, RuleOutput[]>;
  pendingSigUpdates: Array<[string, string]>;
  /** Keys whose "no rule fires" is a verdict (evaluated, or explicitly cleared): reset them to base. */
  clearKeys: Set<string>;
};

/**
 * Decide which shapes a paint pass touches and which of them may be reset to their base look.
 * A reset needs a verdict: the shape was evaluated in this pass (or is cleared on purpose). Passes
 * that only carry cached or partial results (pan/zoom, partial evaluations) never reset shapes
 * they know nothing about, so a toggle's colours cannot be wiped by a later pass.
 */
export function planCanvasPass(params: {
  outputs: Record<string, RuleOutput[]>;
  sigCache: Map<string, string>;
  paintedNodeGone: (key: string) => boolean;
  /** Called for a shape dropped from the cache because its node is gone. */
  onForget?: (key: string) => void;
  runPassSource?: string;
  forceRepaint?: boolean;
  evaluatedKeys?: Set<string>;
  fullPass?: boolean;
  msSinceToggle: number;
  toggleWindowMs: number;
}): CanvasPassPlan & { forceRepaintAfterToggle: boolean } {
  const { outputs, sigCache, paintedNodeGone, evaluatedKeys } = params;
  const isStageHydrated = params.runPassSource === "stage-hydrated";
  const isViewport = isViewportPaintPass(params.runPassSource);
  const inToggleWindow = params.msSinceToggle > 0 && params.msSinceToggle < params.toggleWindowMs;
  const forceRepaintAfterToggle =
    !isStageHydrated && (params.forceRepaint === true || (!isViewport && inToggleWindow));

  const changedOutputs: Record<string, RuleOutput[]> = {};
  const pendingSigUpdates: Array<[string, string]> = [];
  const clearKeys = new Set<string>();
  for (const [key, val] of Object.entries(outputs)) {
    const sig = JSON.stringify(val);
    if (forceRepaintAfterToggle || sigCache.get(key) !== sig || paintedNodeGone(key)) {
      changedOutputs[key] = val;
      pendingSigUpdates.push([key, sig]);
      if (forceRepaintAfterToggle && (!evaluatedKeys || evaluatedKeys.has(key))) {
        clearKeys.add(key);
      }
    }
  }
  // On full passes emit [] (clear) for shapes in sigCache that were not evaluated
  // (e.g. unlinked rule groups). Partial passes never clear. Errored keys are in evaluatedKeys.
  // A shape whose painted node is gone (deleted) needs no clear; forget it instead.
  if (params.fullPass && evaluatedKeys) {
    for (const [key, prevSig] of [...sigCache.entries()]) {
      if (evaluatedKeys.has(key)) continue;
      if (paintedNodeGone(key)) {
        sigCache.delete(key);
        params.onForget?.(key);
      } else if (prevSig !== "[]") {
        changedOutputs[key] = [];
        pendingSigUpdates.push([key, JSON.stringify([])]);
        clearKeys.add(key);
      }
    }
  }
  // Toggle-off passes can yield an empty batch while sigCache still holds prior fills.
  if (
    !evaluatedKeys &&
    !isViewport &&
    params.fullPass !== false &&
    forceRepaintAfterToggle &&
    Object.keys(changedOutputs).length === 0 &&
    sigCache.size > 0
  ) {
    for (const key of sigCache.keys()) {
      changedOutputs[key] = [];
      pendingSigUpdates.push([key, JSON.stringify([])]);
      clearKeys.add(key);
    }
  }
  return { changedOutputs, pendingSigUpdates, clearKeys, forceRepaintAfterToggle };
}

/** Apply evaluated rule outputs to one Konva node; returns its layer for batchDraw. */
export function applyRuleOutputToShape(
  shape: Konva.Node,
  shapeKey: string,
  outputs: RuleOutput[] | undefined,
  defaultStyleByShapeId: Record<string, Record<string, unknown>>,
  options?: {
    forceClear?: boolean;
    /** When set, TS multi-fire tint uses first applied rule (severity/displayOrder) instead of severity-only. */
    pickTsPaintOutput?: (outputs: RuleOutput[]) => RuleOutput | undefined;
    /** When set, non-TS multi-fire fill uses first applied rule (severity/displayOrder) instead of severity-only. */
    pickPaintOutput?: (outputs: RuleOutput[]) => RuleOutput | undefined;
  }
): Konva.Layer | null {
  const firingGroups = (outputs ?? []).filter((o) => o.id && isActiveRuleFill(o.fill));
  const isTsShape = isTimeSeriesTagShape(shape);
  const textLink = shape.attrs.type === "TEXT" && linkedDrawingKind(shape.attrs);
  if (textLink === "timeseries") return shape.getLayer();
  if (textLink === "asset" && !firingGroups.length) {
    setTextFramePaint(shape);
    return shape.getLayer();
  }
  if (shape.attrs.type === "TEXT" && !firingGroups.length && !shape.attrs._originalAttrs) {
    return shape.getLayer();
  }

  if (!textLink && !shape.attrs._originalAttrs) {
    if (isTsShape && shape.opacity() !== 1) {
      shape.opacity(1);
    }
    shape.attrs._originalAttrs =
      shape.attrs.type === "TEXT"
        ? Object.fromEntries(RULE_OUTPUT_KONVA_ATTR_KEYS.map((key) => [key, shape.attrs[key]]))
        : {
            fill: fillWithoutSelectionWash(shape),
            stroke: outlineIgnoringTint(shape),
            strokeWidth: shape.attrs.strokeWidth,
            opacity: isTsShape ? 1 : shape.opacity(),
          };
  }

  const criticalAttrs = {
    id: shape.id(),
    type: shape.attrs.type,
    unselectable: shape.attrs.unselectable,
    locked: shape.attrs.locked,
    name: shape.attrs.name,
    userGenerated: shape.attrs.userGenerated,
    coreAssetExternalId: shape.attrs.coreAssetExternalId,
    coreAssetName: shape.attrs.coreAssetName,
    coreTimeseriesExternalId: shape.attrs.coreTimeseriesExternalId,
    coreTimeseriesSpace: shape.attrs.coreTimeseriesSpace,
    coreTimeseriesName: shape.attrs.coreTimeseriesName,
    coreTimeseriesUnit: shape.attrs.coreTimeseriesUnit,
    parentAssetShapeId: shape.attrs.parentAssetShapeId,
    ...(typeof shape.attrs.parentFileId !== "undefined"
      ? { parentFileId: shape.attrs.parentFileId }
      : {}),
    ...(typeof shape.attrs.pageNumber !== "undefined"
      ? { pageNumber: shape.attrs.pageNumber }
      : {}),
    ...(typeof shape.attrs.groupId !== "undefined" ? { groupId: shape.attrs.groupId } : {}),
  };

  // A linked drawing is painted on top of its look, never of the style it saves.
  const baseStyle =
    (lookNameOf(shape) ? undefined : defaultStyleByShapeId[shapeKey]) ??
    (shape.attrs._originalAttrs as Record<string, unknown> | undefined) ??
    {};

  if (firingGroups.length === 0) {
    if (
      !options?.forceClear &&
      (outputs == null || outputs.length === 0) &&
      !shapeNeedsRuleClearReset(shape, shapeKey, baseStyle, isTsShape)
    ) {
      return shape.getLayer();
    }
    const resetStyle = { ...baseStyle } as Record<string, unknown>;
    if (isTsShape) {
      resetStyle.opacity = 1;
      // TS rule tint is owned by TimeSeriesShapeOverlay (value-driven).
    }
    shape.setAttrs(Object.assign({}, resetStyle, criticalAttrs));
    // A selected shape gets its selection wash back when the rule paint comes off.
    const resetFill = shape.attrs.fill;
    if (
      !isTsShape &&
      shape.attrs[DIAGRAM_ANNOTATION_SELECTED_ATTR] === true &&
      (resetFill == null || resetFill === "" || resetFill === ANNOTATION_DEFAULT_FILL)
    ) {
      const wash = selectionWashFor(shape.attrs);
      if (wash) shape.setAttr("fill", wash);
    }
    return shape.getLayer();
  }

  // TS background tint is value-driven in TimeSeriesShapeOverlay — skip async rule paint here.
  if (isTsShape) {
    return shape.getLayer();
  }

  const paintSource =
    firingGroups.length > 1
      ? ([options?.pickPaintOutput?.(outputs ?? []) ?? pickCanvasWinningRuleOutput(outputs)].filter(
          Boolean
        ) as RuleOutput[])
      : firingGroups;

  const activeRules = paintSource.map((rule) => {
    const { id: _groupId, ...rest } = rule as RuleOutput & { id?: string };
    return rest;
  });

  const strokeOnly = isStrokeOnlyDrawing(shape.attrs);
  const normalizedRules = activeRules.map((rule) => {
    if (strokeOnly) {
      return isActiveRuleFill(rule.fill) ? { stroke: applyRuleStrokeForCanvas(rule.fill) } : {};
    }
    const nextRule: RuleOutput = { ...rule };
    const isDefaultStroke =
      rule.stroke === "rgba(255,255,255, 0.8)" &&
      (rule.strokeWidth === undefined || rule.strokeWidth === 12);
    if (isDefaultStroke) {
      nextRule.stroke = "transparent";
      nextRule.strokeWidth = 0;
    }

    const isDefaultFill = rule.fill === "rgba(255,255,255, 0.8)";
    if (isDefaultFill) {
      nextRule.fill = "transparent";
    } else {
      nextRule.fill = applyRuleFillForCanvas(rule.fill);
    }
    return pickRuleOutputKonvaAttrs(nextRule as Record<string, unknown>);
  });

  const rulesForCanvas = canvasKonvaPaintRulesForShape(shape, normalizedRules);

  if (textLink === "asset") {
    const rule = rulesForCanvas[0];
    setTextFramePaint(shape, {
      ...(typeof rule?.fill === "string" ? { fill: rule.fill } : {}),
      ...(typeof rule?.stroke === "string" ? { stroke: rule.stroke } : {}),
      ...(typeof rule?.strokeWidth === "number" ? { strokeWidth: rule.strokeWidth } : {}),
      ...(typeof rule?.opacity === "number" ? { opacity: rule.opacity } : {}),
    });
    return shape.getLayer();
  }
  shape.setAttrs(Object.assign({}, baseStyle, ...rulesForCanvas, criticalAttrs));
  return shape.getLayer();
}
