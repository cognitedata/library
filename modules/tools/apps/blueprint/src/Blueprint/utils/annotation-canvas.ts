import { dispatchRuleEvalStageHydrated } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { recordAnnotationPlacement } from "@/Blueprint/updates/annotation-record";
import {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
  ANNOTATION_HOVER_FILL,
  type ManualLinkKind,
  TIME_SERIES_CHIP_COLOR,
  isSelectionWash,
  isStrokeOnlyDrawing,
  linkedDrawingKind,
  selectionWashFor,
} from "@/Blueprint/utils/annotation-targets";
import {
  isUnderRuleTint,
  restoreLinkedOutlineAfterTint,
} from "@/Blueprint/utils/canvas-rule-apply";
import { resolveAnnotationShapeRuleGroupsOnAdd } from "@/Blueprint/utils/getBulkRuleGroupIds";
import {
  findKonvaNodeById,
  konvaNodeRuleKey,
  ornateExportShapeRuleKey,
} from "@/Blueprint/utils/rule-shape-keys";
import type { CogniteOrnate, OrnateFileAnnotation } from "@/ornate";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";
import {
  DIAGRAM_ANNOTATION_SELECTED_ATTR,
  HOVER_RESTORE_FILL_ATTR,
  SELECTION_RUNTIME_ATTRS,
  SELECTION_WASH_ATTR,
} from "@/ornate/runtime-attrs";
import { addMinHitRect } from "@/ornate/shapes/min-hit-area";
import { Rect } from "@/ornate/shapes/rect/rect";
import { setTextFramePaint } from "@/ornate/shapes/text/text-frame";
import { getDefaultFillWithOpacity } from "@/ornate/utils/colors";
import { type ShapeLook, applyLook, lookNameOf, removeLook } from "@/ornate/utils/shape-look";
import { createLogger } from "@/utils/logger";
import Color from "color";
import Konva from "konva";

const log = createLogger("annotation-canvas");

/** Cognite yellow-5 — legacy default annotation / drawing-tool fill. */
const LEGACY_ANNOTATION_YELLOW_RGB = { r: 247, g: 196, b: 49 } as const;

export {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
};

export { ANNOTATION_DEFAULT_FILL, ANNOTATION_HOVER_FILL };

/** Approved or suggested annotations with a resolvable asset link (only asset annotations become canvas shapes). */
export function annotationPassesFilters(annotation: OrnateFileAnnotation): boolean {
  // Filter out only rejected annotations; accept approved and suggested
  if (annotation.metadata?.status === "rejected") {
    return false;
  }
  const rt = annotation.resourceType?.toLowerCase();
  if (rt === "unknown") return false;
  if (rt === "asset" && annotation.metadata?.assetExternalId) return true;
  return false;
}

export function stampAnnotationLinkAttrs(
  rectShape: Konva.Node,
  annotation: OrnateFileAnnotation
): void {
  const m = annotation.metadata;
  if (!m) return;
  const rt = annotation.resourceType?.toLowerCase();
  const label = m.text;
  if (rt === "asset" && m.assetExternalId) {
    rectShape.setAttr("coreAssetExternalId", m.assetExternalId);
    if (m.assetSpace) rectShape.setAttr("coreAssetSpace", m.assetSpace);
    rectShape.setAttr("coreAssetName", label || m.assetExternalId);
  }
  if (rt === "timeseries" && m.timeseriesExternalId) {
    rectShape.setAttr("coreTimeseriesExternalId", m.timeseriesExternalId);
    if (m.timeseriesSpace) rectShape.setAttr("coreTimeseriesSpace", m.timeseriesSpace);
    rectShape.setAttr("coreTimeseriesName", label || m.timeseriesExternalId);
  }
  if (rt === "file" && m.fileExternalId) {
    rectShape.setAttr("coreFileExternalId", m.fileExternalId);
    if (m.fileSpace) rectShape.setAttr("coreFileSpace", m.fileSpace);
  }
}

/**
 * @deprecated Import from `@/Blueprint/utils/rule-shape-keys` instead.
 */
export { findKonvaNodeById, konvaNodeMatchesShapeKey } from "@/Blueprint/utils/rule-shape-keys";

/**
 * Stable Konva id for diagram-linked `.drawing` rects.
 *
 * When `parentFileId` is set, **new** rects use `${annotationId}-shape-${parentFileId}` so
 * parallel `onAnnotationsLoad` callbacks never contend for `${annotationId}-shape`. After a
 * reload, imported rects may still use the legacy primary id for page 1 only — we skip if
 * that node matches this file or if it lacks `parentFileId` but matches `annotationPage`.
 */
export function allocateDiagramLinkedShapeId(
  stage: Konva.Stage | undefined,
  annotationId: string,
  parentFileId: string | undefined,
  annotationPage?: number
): { shapeId: string; skip: boolean } {
  const primary = `${annotationId}-shape`;
  if (!stage) {
    return { shapeId: primary, skip: false };
  }
  if (!parentFileId) {
    // No file context — still check primary ID to prevent races between concurrent callbacks.
    return { shapeId: primary, skip: !!findKonvaNodeById(stage, primary) };
  }

  const canonical = `${annotationId}-shape-${parentFileId}`;
  /** Legacy persisted rects: `${parentFileId}-${annotationId}-shape-${parentFileId}` */
  const legacyPrefixed = `${parentFileId}-${annotationId}-shape-${parentFileId}`;
  const ap = annotationPage ?? 1;

  if (findKonvaNodeById(stage, canonical)) {
    return { shapeId: canonical, skip: true };
  }
  if (findKonvaNodeById(stage, legacyPrefixed)) {
    return { shapeId: legacyPrefixed, skip: true };
  }

  const byPrimary = findKonvaNodeById(stage, primary);
  if (byPrimary) {
    const epf = byPrimary.getAttr("parentFileId");
    if (epf != null && String(epf) === String(parentFileId)) {
      return { shapeId: primary, skip: true };
    }
    const pageOnNode = Number(byPrimary.getAttr("pageNumber"));
    if ((epf == null || epf === "") && Number.isFinite(pageOnNode) && pageOnNode === ap) {
      byPrimary.setAttr("parentFileId", parentFileId);
      return { shapeId: primary, skip: true };
    }
  }

  return { shapeId: canonical, skip: false };
}

/**
 * Blueprint diagram rects live on `layers.main` in **stage** coordinates. Preview rects sit
 * inside a scaled FILE_URL group — use client rect vs main so x/y/width/height match after
 * resize (scale) and persist/reload.
 */
export function diagramAnnotationPreviewBoundsOnMainLayer(
  konvaShape: Konva.Node,
  mainLayer: Konva.Layer | undefined
): { x: number; y: number; width: number; height: number } {
  if (mainLayer) {
    const r = konvaShape.getClientRect({ relativeTo: mainLayer });
    return { x: r.x, y: r.y, width: r.width, height: r.height };
  }
  const parent = konvaShape.getParent();
  return {
    x: (parent?.x() || 0) + konvaShape.x(),
    y: (parent?.y() || 0) + konvaShape.y(),
    width: konvaShape.width(),
    height: konvaShape.height(),
  };
}

/** Place a diagram annotation rect over its preview rect, using the sheet's current position and scale. */
export function placeDiagramAnnotationRect(
  rect: Konva.Node,
  preview: Konva.Node,
  mainLayer: Konva.Layer | undefined
): void {
  const b = diagramAnnotationPreviewBoundsOnMainLayer(preview, mainLayer);
  rect.setAttrs({ x: b.x, y: b.y, width: b.width, height: b.height });
  recordAnnotationPlacement(rect, preview);
}

/**
 * Where hydration places an annotation's rect on a loaded sheet (main-layer coordinates), from the
 * sheet's current position and size. The stand-in preview must match the preview rects
 * `FileURL.loadAnnotationsIntoGroup` creates. Undefined while the sheet has no page content.
 */
export function diagramAnnotationBoundsOnSheet(
  sheet: Konva.Node,
  annotation: Pick<OrnateFileAnnotation, "x" | "y" | "width" | "height">,
  mainLayer: Konva.Layer | undefined
): { x: number; y: number; width: number; height: number } | undefined {
  if (!(sheet instanceof Konva.Group)) return undefined;
  const content = sheet.findOne((node: Konva.Node) => node.name() === "pdf-content");
  if (!(content instanceof Konva.Group)) return undefined;
  const preview = new Konva.Rect({
    x: annotation.x * content.width(),
    y: annotation.y * content.height(),
    width: annotation.width * content.width(),
    height: annotation.height * content.height(),
    stroke: "transparent",
    strokeWidth: 1,
    listening: false,
    preventSerialize: true,
  });
  content.add(preview);
  try {
    return diagramAnnotationPreviewBoundsOnMainLayer(preview, mainLayer);
  } finally {
    preview.destroy();
  }
}

/** A diagram annotation rect the way hydration creates it: outline style, link, sheet and page. */
export function createDiagramAnnotationRect({
  annotation,
  shapeId,
  fileId,
  pageNumber,
  bounds,
  stage,
}: {
  annotation: OrnateFileAnnotation;
  shapeId: string;
  fileId: string | undefined;
  pageNumber: number;
  bounds: { x: number; y: number; width: number; height: number };
  stage: Konva.Stage | undefined;
}): Rect {
  const { stroke, dash } = annotationStrokeStyle(annotation);
  const rect = new Rect({
    id: shapeId,
    x: bounds.x,
    y: bounds.y,
    width: bounds.width,
    height: bounds.height,
    fill: ANNOTATION_DEFAULT_FILL,
    stroke,
    dash,
    strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
    cornerRadius: ANNOTATION_DEFAULT_CORNER_RADIUS,
    userGenerated: true,
    name: "drawing",
  });
  stampAnnotationLinkAttrs(rect.shape, annotation);
  if (fileId) {
    rect.shape.setAttr("parentFileId", fileId);
  }
  rect.shape.setAttr("pageNumber", pageNumber);
  configureDefaultDiagramAnnotationMarker(rect.shape, stage, annotation);
  return rect;
}

/** Rule groups new annotation rects of `fileId` start with; rects that have groups keep them. */
export function inheritedAnnotationRuleGroups(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles" | "shapeRuleGroups">,
  fileId: string,
  rects: readonly Konva.Node[]
): Record<string, string[]> {
  const inherited: Record<string, string[]> = {};
  for (const rect of rects) {
    const sid = rect.id();
    if (!sid || blueprint.shapeRuleGroups?.[sid]?.length) continue;
    const ruleIds = resolveAnnotationShapeRuleGroupsOnAdd(blueprint, fileId, {
      coreAssetExternalId: rect.getAttr("coreAssetExternalId"),
    });
    if (ruleIds.length) inherited[sid] = ruleIds;
  }
  return inherited;
}

export const ANNOTATION_ADD_CHUNK_SIZE = 150;

/**
 * Add diagram annotation shapes to the canvas in chunks, placing each rect from its live preview
 * right before adding, deferring while gestures are active, and adopting them into canvas history.
 * Calls `onComplete` exactly once across all outcomes, including when the document is removed or
 * a chunk fails.
 */
export function addAnnotationShapesInChunks(
  viewer: CogniteOrnate,
  shapesToAdd: Rect[],
  previews: Konva.Node[],
  fileId?: string,
  onComplete?: () => void,
  chunkSize = ANNOTATION_ADD_CHUNK_SIZE
): () => void {
  let completed = false;
  let cancelled = false;
  let timerId: ReturnType<typeof setTimeout> | undefined;

  const complete = () => {
    if (completed || cancelled) return;
    completed = true;
    onComplete?.();
  };

  const addChunk = (startIndex: number) => {
    if (cancelled) return;
    try {
      // The document may have been removed (undo/delete) between chunks.
      if (fileId && !findKonvaNodeById(viewer.stage, fileId)) {
        complete();
        return;
      }
      if (viewer.isGestureActive?.()) {
        timerId = setTimeout(() => addChunk(startIndex), 50);
        return;
      }
      const chunk = shapesToAdd.slice(startIndex, startIndex + chunkSize);
      for (let j = 0; j < chunk.length; j++) {
        const preview = previews[startIndex + j];
        if (preview?.getLayer?.()) {
          placeDiagramAnnotationRect(chunk[j].shape, preview, viewer.layers.main);
        }
      }
      viewer.addShape(chunk);
      for (const s of chunk) {
        viewer.moveOverlayToBandTop(s.shape);
      }
      const nextIndex = startIndex + chunkSize;
      if (nextIndex < shapesToAdd.length) {
        timerId = setTimeout(() => addChunk(nextIndex), 0);
      } else {
        viewer.history?.adoptSystemNodes?.(shapesToAdd.map((s) => s.shape));
        // Hydrated rects belong to their document, not to whichever action comes next.
        viewer.history?.scheduleRebase?.();
        if (fileId) {
          viewer.moveTimeseriesLinkedDrawingShapesToTop(fileId);
        }
        dispatchRuleEvalStageHydrated(shapesToAdd.map((s) => konvaNodeRuleKey(s.shape)));
        complete();
      }
    } catch (e) {
      log.error("addAnnotationShapesInChunks error:", e);
      complete();
    }
  };

  addChunk(0);

  return () => {
    cancelled = true;
    if (timerId !== undefined) {
      clearTimeout(timerId);
      timerId = undefined;
    }
  };
}

/**
 * `addAnnotationShapesInChunks`, with its cancel kept in `active` while chunks are still queued
 * (so a page teardown can stop them) and dropped once it completes.
 *
 * The first chunk runs before the call returns, so a sheet whose boxes fit in one chunk completes
 * before the cancel function exists. Reading that cancel from inside `onComplete` once threw
 * ("Cannot access 'cancel' before initialization"), which skipped `onComplete` and left the
 * blueprint on its loading screen.
 */
export function addAnnotationShapesTracked(
  viewer: CogniteOrnate,
  shapesToAdd: Rect[],
  previews: Konva.Node[],
  fileId: string | undefined,
  active: Set<() => void>,
  onComplete: () => void
): void {
  let done = false;
  const handle: { cancel?: () => void } = {};
  const cancel = addAnnotationShapesInChunks(viewer, shapesToAdd, previews, fileId, () => {
    done = true;
    if (handle.cancel) active.delete(handle.cancel);
    onComplete();
  });
  handle.cancel = cancel;
  if (!done) active.add(cancel);
}

/** Persistent stroke so type stays visible when rule engine overwrites fill. */
export function annotationStrokeStyle(annotation: OrnateFileAnnotation): {
  stroke: string;
  dash?: number[];
} {
  const rt = annotation.resourceType?.toLowerCase();
  if (rt === "timeseries") return { stroke: "#0066CC" };
  if (rt === "file") return { stroke: "#9900CC", dash: [4, 4] };
  return { stroke: ANNOTATION_DEFAULT_STROKE };
}

/** Whether a persisted annotation still uses the legacy yellow highlight fill. */
export function isLegacyYellowAnnotationFill(fill: unknown): boolean {
  if (fill == null || fill === "" || fill === "transparent") return false;
  try {
    const [r, g, b] = Color(String(fill)).rgb().array();
    return (
      r === LEGACY_ANNOTATION_YELLOW_RGB.r &&
      g === LEGACY_ANNOTATION_YELLOW_RGB.g &&
      b === LEGACY_ANNOTATION_YELLOW_RGB.b
    );
  } catch {
    return String(fill) === getDefaultFillWithOpacity();
  }
}

/** Diagram-linked asset annotation rect (not a timeseries tag overlay). Lines have no fill to wash. */
export function isDiagramAssetAnnotationDrawing(shape: Konva.Node): boolean {
  if (shape.getAttr("name") !== "drawing") return false;
  if (shape.attrs.type === "TEXT" || isStrokeOnlyDrawing(shape.attrs)) return false;
  const assetId = shape.getAttr("coreAssetExternalId");
  if (assetId == null || String(assetId).trim() === "") return false;
  const tsId = shape.getAttr("coreTimeseriesExternalId");
  if (tsId != null && String(tsId).trim() !== "") return false;
  return true;
}

function shapeFillValue(shape: Konva.Node): unknown {
  return shape.getAttr("fill") ?? shape.attrs?.fill;
}

/** Outline-only fill states eligible for default CDF marker styling (incl. hover wash). */
export function isDefaultAnnotationMarkerFill(fill: unknown): boolean {
  if (fill == null || fill === "" || fill === ANNOTATION_DEFAULT_FILL) return true;
  if (isSelectionWash(fill)) return true;
  if (isLegacyYellowAnnotationFill(fill)) return true;
  return false;
}

/** A rule colour that happens to match the legacy yellow is paint, not a legacy fill to fix. */
function isRulePaintedLikeLegacyFill(shape: Konva.Node): boolean {
  const base = (shape.attrs._originalAttrs as { fill?: unknown } | undefined)?.fill;
  const current = shapeFillValue(shape);
  return (
    base !== undefined &&
    current !== base &&
    isLegacyYellowAnnotationFill(current) &&
    !isLegacyYellowAnnotationFill(base)
  );
}

/**
 * Default diagram asset annotations: magenta outline, hover fill, and selection wash apply here only.
 * Rule-painted fills and non-asset markers are excluded.
 */
export function isDefaultDiagramAnnotationMarker(shape: Konva.Node): boolean {
  if (!isDiagramAssetAnnotationDrawing(shape)) return false;
  if (isRulePaintedLikeLegacyFill(shape)) return false;
  return isDefaultAnnotationMarkerFill(shapeFillValue(shape));
}

function patchOriginalAttrsForAnnotationOutline(
  shape: Konva.Node,
  stroke: string,
  dash: number[] | undefined,
  fillForOriginal: string | unknown,
  cornerRadius: number
): void {
  const existing = (shape.attrs._originalAttrs as Record<string, unknown> | undefined) ?? {};
  shape.attrs._originalAttrs = {
    ...existing,
    fill: fillForOriginal,
    stroke,
    strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
    cornerRadius,
    strokeScaleEnabled: false,
    ...(dash != null ? { dash } : {}),
  };
}

function diagramAnnotationMarkerHitFunc(
  this: Konva.Rect,
  ctx: Konva.Context,
  shape: Konva.Rect
): void {
  const width = shape.width();
  const height = shape.height();
  const corner = shape.cornerRadius();
  const cornerValue = Array.isArray(corner) ? corner[0] : corner;
  const radius = Math.min(Number(cornerValue ?? 0), width / 2, height / 2);
  ctx.beginPath();
  ctx.moveTo(radius, 0);
  ctx.lineTo(width - radius, 0);
  ctx.arc(width - radius, radius, radius, -Math.PI / 2, 0, false);
  ctx.lineTo(width, height - radius);
  ctx.arc(width - radius, height - radius, radius, 0, Math.PI / 2, false);
  ctx.lineTo(radius, height);
  ctx.arc(radius, height - radius, radius, Math.PI / 2, Math.PI, false);
  ctx.lineTo(0, radius);
  ctx.arc(radius, radius, radius, Math.PI, (3 * Math.PI) / 2, false);
  ctx.closePath();
  ctx.fillStrokeShape(shape);
}

/** The marker hit area of a linked drawing, widened like any other thin drawing. */
function linkedDrawingHitFunc(this: Konva.Rect, ctx: Konva.Context, shape: Konva.Rect): void {
  diagramAnnotationMarkerHitFunc.call(this, ctx, shape);
  addMinHitRect(ctx, shape);
}

/** Shapes whose hover handlers are bound (an old save may carry the flag attr without handlers). */
const hoverBound = new WeakSet<Konva.Node>();

function clearRuntimeAttr(node: Konva.Node, key: string): void {
  node.setAttr(key, undefined);
  delete node.attrs[key];
}

function attachDiagramAnnotationHoverHandlers(shape: Konva.Node): void {
  if (hoverBound.has(shape)) return;
  hoverBound.add(shape);
  // Text keeps the flag off its attrs: a linked text must export exactly as it always did.
  if (shape.attrs.type !== "TEXT") shape.setAttr("_diagramAnnotationHoverBound", true);
  shape.setAttr("listening", true);

  shape.on("mouseenter", () => {
    const wash = takesSelectionWash(shape);
    if (!wash) return;
    if (shape.attrs.type === "TEXT") {
      shape.setAttr(SELECTION_WASH_ATTR, wash);
    } else {
      const current = shapeFillValue(shape);
      if (isSelectionWash(current)) return;
      shape.setAttr(HOVER_RESTORE_FILL_ATTR, current);
      shape.setAttr("fill", wash);
    }
    shape.getLayer()?.batchDraw();
  });

  shape.on("mouseleave", () => {
    if (shape.getAttr(DIAGRAM_ANNOTATION_SELECTED_ATTR) === true) {
      return;
    }
    const restore = shape.getAttr(HOVER_RESTORE_FILL_ATTR);
    if (shape.attrs.type === "TEXT") {
      clearRuntimeAttr(shape, SELECTION_WASH_ATTR);
    } else if (restore !== undefined) {
      // A rule that painted the box while the pointer was on it keeps its colour.
      if (isSelectionWash(shapeFillValue(shape))) shape.setAttr("fill", restore);
      shape.setAttr(HOVER_RESTORE_FILL_ATTR, undefined);
    } else if (takesSelectionWash(shape)) {
      shape.setAttr("fill", ANNOTATION_DEFAULT_FILL);
    }
    shape.getLayer()?.batchDraw();
  });
}

function normalizeStrokeColor(stroke: unknown): string {
  if (stroke == null || stroke === "") return "";
  try {
    return Color(String(stroke)).hex().toLowerCase();
  } catch {
    return String(stroke).toLowerCase();
  }
}

/** Apply CDF outline style; returns true when attrs changed. */
export function applyCdfAnnotationOutlineStyle(
  shape: Konva.Node,
  annotation: OrnateFileAnnotation
): boolean {
  const { stroke, dash } = annotationStrokeStyle(annotation);
  const currentFill = shapeFillValue(shape);
  const needsFillFix =
    isLegacyYellowAnnotationFill(currentFill) && !isRulePaintedLikeLegacyFill(shape);
  const currentStroke = shape.getAttr("stroke") ?? shape.attrs?.stroke;
  const currentWidth = Number(shape.getAttr("strokeWidth") ?? shape.attrs?.strokeWidth ?? 0);
  const currentRadius = Number(shape.getAttr("cornerRadius") ?? shape.attrs?.cornerRadius ?? 0);

  const strokeDiffers = normalizeStrokeColor(currentStroke) !== normalizeStrokeColor(stroke);
  const widthDiffers = currentWidth !== ANNOTATION_DEFAULT_STROKE_WIDTH;
  const radiusDiffers = currentRadius !== ANNOTATION_DEFAULT_CORNER_RADIUS;

  if (!needsFillFix && !strokeDiffers && !widthDiffers && !radiusDiffers) {
    return false;
  }

  if (needsFillFix) {
    shape.setAttr("fill", ANNOTATION_DEFAULT_FILL);
  }
  shape.setAttr("stroke", stroke);
  shape.setAttr("strokeWidth", ANNOTATION_DEFAULT_STROKE_WIDTH);
  shape.setAttr("cornerRadius", ANNOTATION_DEFAULT_CORNER_RADIUS);
  if (dash != null) {
    shape.setAttr("dash", dash);
  } else {
    shape.setAttr("dash", undefined);
  }
  const fillForOriginal = needsFillFix ? ANNOTATION_DEFAULT_FILL : shapeFillValue(shape);
  patchOriginalAttrsForAnnotationOutline(
    shape,
    stroke,
    dash,
    fillForOriginal,
    ANNOTATION_DEFAULT_CORNER_RADIUS
  );
  return true;
}

/**
 * Single entry point for default diagram asset annotation markers: outline, hit region, and hover.
 * Linked drawings get their linked look instead (`syncLinkedShapeLook`). Returns true when the
 * shape is (or becomes) a configured default marker, or when its linked look changed.
 */
export function configureDefaultDiagramAnnotationMarker(
  shape: Konva.Node,
  _stage: Konva.Stage | undefined,
  annotation?: OrnateFileAnnotation
): boolean {
  const lookChanged = syncLinkedShapeLook(shape);
  if (shape.attrs.type === "TEXT") return lookChanged;
  if (lookNameOf(shape)) return lookChanged;
  const annotationForStyle =
    annotation ??
    ({
      resourceType: "asset",
      x: 0,
      y: 0,
      width: 0,
      height: 0,
    } as OrnateFileAnnotation);

  if (isDefaultDiagramAnnotationMarker(shape)) {
    applyCdfAnnotationOutlineStyle(shape, annotationForStyle);
  }

  if (!isDefaultDiagramAnnotationMarker(shape)) {
    return lookChanged;
  }

  const { stroke, dash } = annotationStrokeStyle(annotationForStyle);

  shape.setAttr("strokeScaleEnabled", false);
  shape.setAttr("stroke", stroke);
  shape.setAttr("strokeWidth", ANNOTATION_DEFAULT_STROKE_WIDTH);
  shape.setAttr("cornerRadius", ANNOTATION_DEFAULT_CORNER_RADIUS);
  if (dash != null) {
    shape.setAttr("dash", dash);
  }

  const rectShape = shape as Konva.Rect;
  rectShape.hitFunc(diagramAnnotationMarkerHitFunc);

  attachDiagramAnnotationHoverHandlers(shape);

  const fillForOriginal = shapeFillValue(shape);
  patchOriginalAttrsForAnnotationOutline(
    shape,
    stroke,
    dash,
    fillForOriginal,
    ANNOTATION_DEFAULT_CORNER_RADIUS
  );

  return true;
}

/** Linked time series rectangle that shows its own look (no rule tint over it, nothing painted). */
function isTimeSeriesWashTarget(shape: Konva.Node): boolean {
  if (shape.getAttr("name") !== "drawing") return false;
  if (shape.attrs.type === "TEXT" || isStrokeOnlyDrawing(shape.attrs)) return false;
  if (linkedDrawingKind(shape.attrs) !== "timeseries") return false;
  if (isUnderRuleTint(shape)) return false;
  const fill = shapeFillValue(shape);
  return fill == null || fill === "" || fill === ANNOTATION_DEFAULT_FILL || isSelectionWash(fill);
}

/**
 * The wash a shape takes on selection and hover, or undefined: magenta for asset boxes and
 * asset-linked text, navy for time series rectangles (see `selectionWashFor`). Rectangles that a
 * rule painted take none; text decides at draw time (see `textSelectionWash`).
 */
function takesSelectionWash(shape: Konva.Node): string | undefined {
  if (shape.getAttr("name") !== "drawing") return undefined;
  const wash = selectionWashFor(shape.attrs);
  if (!wash) return undefined;
  if (shape.attrs.type === "TEXT") return wash;
  return isDefaultDiagramAnnotationMarker(shape) || isTimeSeriesWashTarget(shape)
    ? wash
    : undefined;
}

/** The wash a node shows now: text keeps it in an attr, rectangles on their fill. */
function shownWash(node: Konva.Node): unknown {
  return node.attrs.type === "TEXT" ? node.attrs[SELECTION_WASH_ATTR] : shapeFillValue(node);
}

/** Apply or clear the persistent wash on linked shapes (asset or time series) while selected. */
export function setDiagramAnnotationSelection(
  stage: Konva.Stage | undefined,
  selectedNodes: Konva.Node[]
): void {
  if (!stage) return;
  const selectedIds = new Set(selectedNodes.map((n) => n.id()).filter(Boolean));
  let changed = false;
  stage.find(".drawing").forEach((node) => {
    const wash = selectedIds.has(node.id()) ? takesSelectionWash(node) : undefined;
    const wasSel = node.getAttr(DIAGRAM_ANNOTATION_SELECTED_ATTR) === true;
    const isText = node.attrs.type === "TEXT";
    if (wash) {
      if (wasSel && shownWash(node) === wash) return;
      node.setAttr(DIAGRAM_ANNOTATION_SELECTED_ATTR, true);
      node.setAttr(isText ? SELECTION_WASH_ATTR : "fill", wash);
      changed = true;
    } else if (wasSel) {
      clearRuntimeAttr(node, DIAGRAM_ANNOTATION_SELECTED_ATTR);
      if (isText) {
        clearRuntimeAttr(node, SELECTION_WASH_ATTR);
      } else if (isSelectionWash(shapeFillValue(node))) {
        node.setAttr("fill", ANNOTATION_DEFAULT_FILL);
      }
      changed = true;
    }
  });
  if (changed) {
    stage.getLayers().forEach((layer) => layer.batchDraw());
  }
}

/** Migrate legacy annotation markers to CDF magenta outline. */
export function restyleLegacyAnnotationMarkerIfNeeded(
  shape: Konva.Node,
  annotation: OrnateFileAnnotation,
  stage?: Konva.Stage
): void {
  configureDefaultDiagramAnnotationMarker(shape, stage, annotation);
}

/** Restyle persisted diagram annotation rects after canvas import. */
export function restyleLegacyDiagramAnnotationMarkersOnStage(
  stage: Konva.Stage | undefined
): number {
  if (!stage) return 0;
  let count = 0;
  stage.find(".drawing").forEach((node) => {
    if (configureDefaultDiagramAnnotationMarker(node, stage)) {
      count += 1;
    }
  });
  if (count > 0) {
    stage.getLayers().forEach((layer) => layer.batchDraw());
  }
  return count;
}

/** Screen pixels around a linked line that react to the pointer (the line itself is 3 px). */
const LINKED_LINE_HIT_STROKE_WIDTH = 12;

function linkedShapeLook(shape: Konva.Node, kind: ManualLinkKind): ShapeLook {
  const attrs: Record<string, unknown> = {
    stroke: kind === "asset" ? ANNOTATION_DEFAULT_STROKE : TIME_SERIES_CHIP_COLOR,
    strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
    strokeScaleEnabled: false,
    dash: undefined,
    opacity: 1,
    listening: true,
    // Hover / selection wash state belongs to the look too, so a save never writes it.
    ...Object.fromEntries(SELECTION_RUNTIME_ATTRS.map((key) => [key, undefined])),
    _diagramAnnotationHoverBound: undefined,
  };
  if (isStrokeOnlyDrawing(shape.attrs)) {
    // Rule colors go to the stroke; a fill would never show on a line.
    attrs.fill = undefined;
    attrs.hitStrokeWidth = LINKED_LINE_HIT_STROKE_WIDTH;
  } else {
    attrs.fill = ANNOTATION_DEFAULT_FILL;
  }
  // `attrs.type`, not `getAttr("type")`: Konva answers that with its own `getType()`.
  if (kind === "asset" && shape.attrs.type === "RECT") {
    attrs.cornerRadius = ANNOTATION_DEFAULT_CORNER_RADIUS;
    attrs.hitFunc = linkedDrawingHitFunc;
  }
  return { name: kind, attrs };
}

/**
 * Drawings linked to an asset look like a default annotation box (hover and selection wash
 * included); drawings linked to a time series get a chip-navy outline. The look goes on top of the
 * saved style and comes off with the link. Returns true when the look changed.
 */
export function syncLinkedShapeLook(shape: Konva.Node): boolean {
  const kind = linkedDrawingKind(shape.attrs);
  if (shape.attrs.type === "TEXT") {
    if (kind && !lookNameOf(shape) && shape.attrs._originalAttrs) {
      const { text: _wording, ...basePaint } = shape.attrs._originalAttrs;
      shape.setAttrs(basePaint);
      shape.setAttr("_originalAttrs", undefined);
    }
    if (kind === "asset") attachDiagramAnnotationHoverHandlers(shape);
    if (shape.attrs[SELECTION_WASH_ATTR] !== undefined) {
      // Linked, relinked or unlinked while washed: the wash follows the link.
      const wash = selectionWashFor(shape.attrs);
      if (wash) shape.setAttr(SELECTION_WASH_ATTR, wash);
      else clearRuntimeAttr(shape, SELECTION_WASH_ATTR);
    }
    if (kind === "timeseries") {
      return applyLook(shape, {
        name: "timeseries",
        attrs: { fill: "#FFFFFF", textBackground: TIME_SERIES_CHIP_COLOR, textBorder: undefined },
      });
    }
    if (kind !== "asset" || lookNameOf(shape)) setTextFramePaint(shape);
    return removeLook(shape);
  }
  if (!kind) {
    restoreLinkedOutlineAfterTint(shape);
    return removeLook(shape);
  }
  if (!applyLook(shape, linkedShapeLook(shape, kind))) return false;
  if (!isStrokeOnlyDrawing(shape.attrs)) attachDiagramAnnotationHoverHandlers(shape);
  return true;
}

/** Put on or take off the linked look of `nodes` and of the drawings inside them (paste, undo). */
export function syncLinkedShapeLooks(nodes: Iterable<Konva.Node>): number {
  let count = 0;
  const sync = (node: Konva.Node) => {
    if (syncLinkedShapeLook(node)) count += 1;
  };
  for (const node of nodes) {
    sync(node);
    if (node.attrs.type !== "FILE_URL" && "find" in node && typeof node.find === "function") {
      (node as Konva.Container).find(".drawing").forEach(sync);
    }
  }
  return count;
}

/** Rewrite yellow defaultStyle map entries so rule reset does not restore legacy fill. */
export function migrateLegacyAnnotationDefaultStyles(
  defaultStyleAttributesByOrnateShapeId:
    | BlueprintDefinition["defaultStyleAttributesByOrnateShapeId"]
    | undefined
): BlueprintDefinition["defaultStyleAttributesByOrnateShapeId"] {
  if (!defaultStyleAttributesByOrnateShapeId) return defaultStyleAttributesByOrnateShapeId;
  let changed = false;
  const next: NonNullable<BlueprintDefinition["defaultStyleAttributesByOrnateShapeId"]> = {};
  for (const [shapeId, style] of Object.entries(defaultStyleAttributesByOrnateShapeId)) {
    if (style?.fill != null && isLegacyYellowAnnotationFill(style.fill)) {
      next[shapeId] = {
        ...style,
        fill: ANNOTATION_DEFAULT_FILL,
        stroke: ANNOTATION_DEFAULT_STROKE,
      };
      changed = true;
    } else {
      next[shapeId] = style;
    }
  }
  return changed ? next : defaultStyleAttributesByOrnateShapeId;
}

/** For manual click-to-canvas conversion (any linked type). */
export function annotationHasDrawableLink(annotation: OrnateFileAnnotation): boolean {
  const rt = annotation.resourceType?.toLowerCase();
  if (rt === "asset" && annotation.metadata?.assetExternalId) return true;
  return false;
}

export type DiagramAnnotationSuppression = {
  parentFileId: string;
  annotationId: string;
};

/** Placeholder prefix on raw DMS annotations before FILE_URL shape id is applied. */
export const DIAGRAM_ANNOTATION_ID_PLACEHOLDER = "__shape__";

/**
 * Stable annotation edge id for suppression tombstones.
 * Runtime `annotation.id` is often `${parentFileId}-${edgeExternalId}` after FILE_URL load.
 */
export function canonicalDiagramAnnotationId(annotationId: string, parentFileId?: string): string {
  const id = String(annotationId ?? "").trim();
  if (!id) return id;
  const placeholderPrefix = `${DIAGRAM_ANNOTATION_ID_PLACEHOLDER}-`;
  if (id.startsWith(placeholderPrefix)) {
    return id.slice(placeholderPrefix.length);
  }
  if (parentFileId) {
    const filePrefix = `${String(parentFileId)}-`;
    if (id.startsWith(filePrefix)) {
      return id.slice(filePrefix.length);
    }
  }
  return id;
}

export function isDiagramAnnotationSuppressed(
  suppressedIds: Set<string>,
  annotationId: string,
  parentFileId?: string
): boolean {
  const canonical = canonicalDiagramAnnotationId(annotationId, parentFileId);
  if (suppressedIds.has(canonical)) return true;
  if (suppressedIds.has(annotationId)) return true;
  if (parentFileId && suppressedIds.has(`${parentFileId}-${canonical}`)) return true;
  return false;
}

/** Parse CDF annotation id from a diagram-linked Konva shape id. */
export function extractDiagramAnnotationIdFromShapeKey(
  shapeKey: string,
  parentFileId?: string
): string | undefined {
  const key = shapeKey.trim();
  if (!key) return undefined;

  if (parentFileId) {
    const pf = String(parentFileId);
    const legacyPrefix = `${pf}-`;
    const legacySuffix = `-shape-${pf}`;
    if (key.startsWith(legacyPrefix) && key.endsWith(legacySuffix)) {
      return key.slice(legacyPrefix.length, -legacySuffix.length) || undefined;
    }
    const canonicalSuffix = `-shape-${pf}`;
    if (key.endsWith(canonicalSuffix)) {
      return key.slice(0, -canonicalSuffix.length) || undefined;
    }
  }

  const primarySuffix = "-shape";
  if (key.endsWith(primarySuffix)) {
    return key.slice(0, -primarySuffix.length) || undefined;
  }
  return undefined;
}

/**
 * True for a rule-assignment key of an annotation on one of `documentIds`, in either id format
 * (`<annotationId>-shape-<fileId>` or legacy `<fileId>-<annotationId>-shape-<fileId>`). Such keys
 * outlive their annotation rects, which may not even be on the canvas yet.
 */
export function isAnnotationKeyOfDocuments(key: string, documentIds: ReadonlySet<string>): boolean {
  if (documentIds.size === 0) return false;
  const marker = key.lastIndexOf("-shape-");
  if (marker < 0) return false;
  const fileId = key.slice(marker + "-shape-".length);
  return (
    documentIds.has(fileId) && extractDiagramAnnotationIdFromShapeKey(key, fileId) !== undefined
  );
}

/**
 * A diagram annotation rect that a document created for itself (not a user drawing and not a
 * time-series shape). Recognised by its id pattern, so older saved rects match too.
 */
export function isDiagramAnnotationShape(node: Konva.Node): boolean {
  const a = node.attrs;
  if (a.name !== "drawing" || a.parentAssetShapeId) return false;
  const parentFileId = a.parentFileId;
  if (parentFileId === undefined || parentFileId === null || parentFileId === "") return false;
  return (
    extractDiagramAnnotationIdFromShapeKey(String(a.id ?? ""), String(parentFileId)) !== undefined
  );
}

/**
 * Tombstones are "sticky": saves/loads union the ids from earlier snapshots into the live export.
 * Undoing a delete must be able to remove an id again, so history records the ids it just
 * un-suppressed here and the merge helpers ignore stale copies of them for a short while.
 */
const UNSUPPRESS_GUARD_MS = 15_000;
const unsuppressGuard = new Map<string, number>();

const guardKey = (parentFileId: string, annotationId: string) =>
  `${parentFileId}\u0000${annotationId}`;

export function noteDiagramAnnotationsUnsuppressed(
  items: DiagramAnnotationSuppression[],
  now: number = Date.now()
): void {
  for (const { parentFileId, annotationId } of items) {
    if (parentFileId && annotationId) {
      unsuppressGuard.set(guardKey(parentFileId, annotationId), now + UNSUPPRESS_GUARD_MS);
    }
  }
}

function isGuardedUnsuppressed(parentFileId: string, annotationId: string, now = Date.now()) {
  const key = guardKey(parentFileId, annotationId);
  const expires = unsuppressGuard.get(key);
  if (expires === undefined) return false;
  if (expires <= now) {
    unsuppressGuard.delete(key);
    return false;
  }
  return true;
}

/** Test helper. */
export function resetDiagramAnnotationUnsuppressGuard(): void {
  unsuppressGuard.clear();
}

/** Suppressed annotation ids stored on the parent FILE_URL shape (persisted via shapeConfig). */
function readSuppressedDiagramAnnotationIdsFromAttrs(
  attrs: Record<string, unknown> | undefined
): string[] {
  const raw = attrs?.suppressedDiagramAnnotationIds;
  if (!Array.isArray(raw)) return [];
  return raw.map(String).filter(Boolean);
}

/**
 * Deleted-annotation tombstones of a split document, rewritten for its pages: the pages have new
 * shape ids, so ids still prefixed with the original document's id would no longer match.
 */
export function suppressedIdsForSplitPages(
  attrs: Record<string, unknown> | undefined,
  sourceFileId: string
): string[] {
  return [
    ...new Set(
      readSuppressedDiagramAnnotationIdsFromAttrs(attrs).map((id) =>
        canonicalDiagramAnnotationId(id, sourceFileId)
      )
    ),
  ];
}

function collectSuppressedIdsByFileUrlShape(
  shapes: OrnateShapeObject[] | undefined
): Map<string, Set<string>> {
  const byFile = new Map<string, Set<string>>();
  for (const shape of flattenOrnateExport(shapes ?? [])) {
    if (shape.attrs?.type !== "FILE_URL") continue;
    const shapeId = ornateExportShapeRuleKey(shape.attrs);
    if (!shapeId) continue;
    const ids = readSuppressedDiagramAnnotationIdsFromAttrs(shape.attrs as Record<string, unknown>);
    if (!ids.length) continue;
    const set = byFile.get(shapeId) ?? new Set<string>();
    for (const id of ids) set.add(id);
    byFile.set(shapeId, set);
  }
  return byFile;
}

/** Keep tombstones when doLoad / save replaces ornateShapes with a live canvas export. */
export function mergeSuppressedDiagramAnnotationIdsIntoExport(
  exported: OrnateShapeObject[],
  ...sources: (OrnateShapeObject[] | undefined)[]
): OrnateShapeObject[] {
  const byFile = new Map<string, Set<string>>();
  for (const src of sources) {
    for (const [fileId, ids] of collectSuppressedIdsByFileUrlShape(src)) {
      const set = byFile.get(fileId) ?? new Set<string>();
      for (const id of ids) set.add(id);
      byFile.set(fileId, set);
    }
  }
  if (byFile.size === 0) return exported;

  return exported.map((shape) => {
    if (shape.attrs?.type !== "FILE_URL") return shape;
    const shapeId = ornateExportShapeRuleKey(shape.attrs);
    const toMerge = shapeId ? byFile.get(shapeId) : undefined;
    if (!toMerge?.size) return shape;
    const existing = readSuppressedDiagramAnnotationIdsFromAttrs(
      shape.attrs as Record<string, unknown>
    );
    const existingSet = new Set(existing);
    const mergeable = [...toMerge].filter(
      (id) => existingSet.has(id) || !isGuardedUnsuppressed(shapeId, id)
    );
    const merged = [...new Set([...existing, ...mergeable])];
    if (merged.length === existing.length && merged.every((id, index) => id === existing[index])) {
      return shape;
    }
    return {
      ...shape,
      attrs: {
        ...shape.attrs,
        suppressedDiagramAnnotationIds: merged,
      },
    };
  });
}

/** Stamp persisted tombstones onto live FILE_URL nodes before annotation hydration. */
export function stampSuppressedDiagramAnnotationsFromOrnateShapes(
  stage: Konva.Stage | undefined,
  shapes: OrnateShapeObject[] | undefined
): void {
  if (!stage || !shapes?.length) return;
  const suppressions: DiagramAnnotationSuppression[] = [];
  for (const [parentFileId, ids] of collectSuppressedIdsByFileUrlShape(shapes)) {
    for (const annotationId of ids) {
      if (isGuardedUnsuppressed(parentFileId, annotationId)) continue;
      suppressions.push({ parentFileId, annotationId });
    }
  }
  applyDiagramAnnotationSuppressionsOnStage(stage, suppressions);
}

export function getSuppressedDiagramAnnotationIdsForFile(
  blueprint: BlueprintDefinition | undefined,
  parentFileId: string,
  stage?: Konva.Stage
): Set<string> {
  const merged = new Set<string>();
  if (blueprint?.ornateShapes?.length && parentFileId) {
    for (const shape of flattenOrnateExport(blueprint.ornateShapes)) {
      const shapeId = ornateExportShapeRuleKey(shape.attrs);
      if (shapeId !== parentFileId) continue;
      for (const id of readSuppressedDiagramAnnotationIdsFromAttrs(
        shape.attrs as Record<string, unknown>
      )) {
        if (isGuardedUnsuppressed(parentFileId, id)) continue;
        merged.add(id);
      }
      break;
    }
  }
  if (stage && parentFileId) {
    const fileNode = findKonvaNodeById(stage, parentFileId);
    for (const id of readSuppressedDiagramAnnotationIdsFromAttrs({
      suppressedDiagramAnnotationIds: fileNode?.getAttr?.("suppressedDiagramAnnotationIds"),
    })) {
      merged.add(id);
    }
  }
  return merged;
}

export function suppressDiagramAnnotationsInExport(
  shapes: OrnateShapeObject[] | undefined,
  suppressions: DiagramAnnotationSuppression[]
): OrnateShapeObject[] {
  if (!shapes?.length || !suppressions.length) return shapes ?? [];

  const byFile = new Map<string, Set<string>>();
  for (const { parentFileId, annotationId } of suppressions) {
    if (!parentFileId || !annotationId) continue;
    const set = byFile.get(parentFileId) ?? new Set<string>();
    set.add(annotationId);
    byFile.set(parentFileId, set);
  }
  if (byFile.size === 0) return shapes;

  const walk = (shape: OrnateShapeObject): OrnateShapeObject => {
    const shapeId = ornateExportShapeRuleKey(shape.attrs);
    const toAdd = byFile.get(shapeId);
    let next: OrnateShapeObject = shape;
    if (toAdd?.size) {
      const existing = (shape.attrs as Record<string, unknown>).suppressedDiagramAnnotationIds;
      const merged = new Set<string>([
        ...(Array.isArray(existing) ? existing.map(String) : []),
        ...toAdd,
      ]);
      next = {
        ...shape,
        attrs: {
          ...shape.attrs,
          suppressedDiagramAnnotationIds: [...merged],
        },
      };
    }
    if (shape.children?.length) {
      return { ...next, children: shape.children.map(walk) };
    }
    return next;
  };

  return shapes.map(walk);
}

/** Stamp suppressed annotation ids onto live FILE_URL Konva nodes before canvas export. */
export function applyDiagramAnnotationSuppressionsOnStage(
  stage: Konva.Stage,
  suppressions: DiagramAnnotationSuppression[]
): void {
  if (!suppressions.length) return;

  const byFile = new Map<string, Set<string>>();
  for (const { parentFileId, annotationId } of suppressions) {
    if (!parentFileId || !annotationId) continue;
    const set = byFile.get(parentFileId) ?? new Set<string>();
    set.add(annotationId);
    byFile.set(parentFileId, set);
  }

  for (const [parentFileId, ids] of byFile) {
    // A fresh delete supersedes any earlier undo of the same annotation.
    for (const id of ids) unsuppressGuard.delete(guardKey(parentFileId, id));
    const fileNode = findKonvaNodeById(stage, parentFileId);
    if (!fileNode) continue;
    const existing = fileNode.getAttr("suppressedDiagramAnnotationIds");
    const merged = new Set<string>([
      ...(Array.isArray(existing) ? existing.map(String) : []),
      ...ids,
    ]);
    fileNode.setAttr("suppressedDiagramAnnotationIds", [...merged]);
  }
}
