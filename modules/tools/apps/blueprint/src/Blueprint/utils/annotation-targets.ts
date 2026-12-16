/**
 * What a canvas shape stands for, read from its attrs. One place for the questions the rule,
 * paint, badge and link code all ask: is this an asset annotation (a diagram annotation box, or a
 * drawing linked to an asset), a drawing linked to a time series, or a time series chip?
 */

import { HOVER_RESTORE_FILL_ATTR } from "@/ornate/runtime-attrs";

/** Marks drawings linked from the Inspector. Diagram annotation boxes and chips never carry it. */
export const MANUAL_LINK_ATTR = "manualLink";

export type ManualLinkKind = "asset" | "timeseries";

/** Chip navy (see `addTimeSeriesToCanvas`): the outline of drawings linked to a time series. */
export const TIME_SERIES_CHIP_COLOR = "#1A1A2E";
export const ANNOTATION_DEFAULT_STROKE = "#d46ce3";
export const ANNOTATION_DEFAULT_STROKE_WIDTH = 3;
export const ANNOTATION_DEFAULT_CORNER_RADIUS = 4;

/** Attrs an asset link writes and an unlink clears. */
export const ASSET_LINK_ATTRS = ["coreAssetExternalId", "coreAssetSpace", "coreAssetName"] as const;

/** Attrs a time series link writes (the ones a chip carries) and an unlink clears. */
export const TIMESERIES_LINK_ATTRS = [
  "coreTimeseriesExternalId",
  "coreTimeseriesSpace",
  "coreTimeseriesName",
  "coreTimeseriesUnit",
] as const;

/** Attrs whose change makes a shape start or stop being linked. */
export const LINK_ATTRS: readonly string[] = [
  ...ASSET_LINK_ATTRS,
  ...TIMESERIES_LINK_ATTRS,
  MANUAL_LINK_ATTR,
];

type ShapeAttrs = Record<string, unknown> | null | undefined;

/** Path drawings are `LINE` shapes; `PATH` is kept for older saves. */
const LINKABLE_DRAWING_TYPES: ReadonlySet<unknown> = new Set(["RECT", "CIRCLE", "LINE", "PATH"]);

/** Diagram annotation box ids (`<annotationId>-shape[-<fileId>]`), also on old saves without `parentFileId`. */
const DIAGRAM_BOX_ID = /-shape(?:-|$)/;

function hasValue(value: unknown): boolean {
  return value !== undefined && value !== null && String(value).trim() !== "";
}

/** Lines and paths: they have no inside, so their outline carries the link look and rule colors. */
export function isStrokeOnlyDrawing(attrs: ShapeAttrs): boolean {
  return attrs?.type === "LINE" || attrs?.type === "PATH";
}

/** A rectangle, circle, line or path the user drew: the shapes a link turns into an annotation. */
export function isLinkableDrawing(attrs: ShapeAttrs): boolean {
  if (attrs?.type === "TEXT") {
    return (
      !attrs.preventSerialize &&
      !hasValue(attrs.coreFileExternalId) &&
      !hasValue(attrs.parentAssetShapeId)
    );
  }
  return (
    attrs?.userGenerated === true &&
    LINKABLE_DRAWING_TYPES.has(attrs.type) &&
    !hasValue(attrs.parentFileId) &&
    !hasValue(attrs.parentAssetShapeId) &&
    !DIAGRAM_BOX_ID.test(String(attrs.id ?? ""))
  );
}

/** A drawing linked to an asset, from the Inspector or before links were marked. */
export function isAssetLinkedDrawing(attrs: ShapeAttrs): boolean {
  return (
    isLinkableDrawing(attrs) &&
    hasValue(attrs?.coreAssetExternalId) &&
    !hasValue(attrs?.coreTimeseriesExternalId)
  );
}

/** A drawing linked to a time series from the Inspector. */
export function isTimeseriesLinkedDrawing(attrs: ShapeAttrs): boolean {
  return (
    attrs?.[MANUAL_LINK_ATTR] === "timeseries" &&
    isLinkableDrawing(attrs) &&
    hasValue(attrs?.coreTimeseriesExternalId)
  );
}

export function linkedDrawingKind(attrs: ShapeAttrs): ManualLinkKind | undefined {
  if (isAssetLinkedDrawing(attrs)) return "asset";
  if (isTimeseriesLinkedDrawing(attrs)) return "timeseries";
  return undefined;
}

/** A time series chip: every shape with a time series except the ones a link marked. */
export function isTimeSeriesChip(attrs: ShapeAttrs): boolean {
  return hasValue(attrs?.coreTimeseriesExternalId) && attrs?.[MANUAL_LINK_ATTR] !== "timeseries";
}

/** A rect a document created for one of its annotations (not a time series shape). */
export function isDiagramAnnotationBox(attrs: ShapeAttrs): boolean {
  return (
    attrs?.type !== "TEXT" &&
    hasValue(attrs?.parentFileId) &&
    !attrs?.parentAssetShapeId &&
    !hasValue(attrs?.coreTimeseriesExternalId)
  );
}

/**
 * An asset annotation: a diagram annotation box or a drawing linked to an asset. Both get the same
 * rule groups (`resolveAssetAnnotationRuleGroupIds`), rule colors and relation badges.
 */
export function isAssetAnnotationTarget(attrs: ShapeAttrs): boolean {
  return isDiagramAnnotationBox(attrs) || isAssetLinkedDrawing(attrs);
}

/** Default fill for diagram-linked annotation markers (CDF outline style). */
export const ANNOTATION_DEFAULT_FILL = "transparent";

/** Transparent magenta wash on hover and selection of asset annotations. */
export const ANNOTATION_HOVER_FILL = "rgba(212, 108, 227, 0.25)";

/** The chip navy as a light wash on hover and selection of drawings linked to a time series. */
export const TIME_SERIES_HOVER_FILL = "rgba(26, 26, 46, 0.2)";

/** The one question every wash check asks: is this fill a selection or hover wash? */
export function isSelectionWash(fill: unknown): boolean {
  return fill === ANNOTATION_HOVER_FILL || fill === TIME_SERIES_HOVER_FILL;
}

/**
 * The wash a shape takes when selected or hovered, by what it is linked to: magenta for asset
 * annotations (diagram boxes, drawings and text linked to an asset), navy for drawings linked to a
 * time series. Chips, time-series-linked text, lines and unlinked shapes take none.
 */
export function selectionWashFor(attrs: ShapeAttrs): string | undefined {
  if (attrs?.type === "TEXT") {
    return linkedDrawingKind(attrs) === "asset" ? ANNOTATION_HOVER_FILL : undefined;
  }
  if (isStrokeOnlyDrawing(attrs)) return undefined;
  if (isTimeseriesLinkedDrawing(attrs)) return TIME_SERIES_HOVER_FILL;
  if (hasValue(attrs?.coreTimeseriesExternalId)) return undefined;
  return hasValue(attrs?.coreAssetExternalId) ? ANNOTATION_HOVER_FILL : undefined;
}

/**
 * The fill a shape keeps as its own: a selection or hover wash is never the fill a rule restores
 * or a save writes.
 */
export function fillWithoutSelectionWash(shape: {
  attrs: { fill?: unknown; _diagramAnnotationHoverRestoreFill?: unknown };
}): unknown {
  const fill = shape.attrs.fill;
  if (!isSelectionWash(fill)) return fill;
  return shape.attrs[HOVER_RESTORE_FILL_ATTR] ?? ANNOTATION_DEFAULT_FILL;
}
