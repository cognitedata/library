import {
  boxEdgeId,
  canvasNodeIds,
  diffSheetAnnotations,
  indexDiagramBoxesBySheet,
  sheetPage,
} from "@/Blueprint/updates/annotation-diff";
import { readAnnotationAsset, readAnnotationBox } from "@/Blueprint/updates/annotation-record";
import { listBlueprintSheets } from "@/Blueprint/updates/sheets";
import {
  ANNOTATION_HOVER_FILL,
  canonicalDiagramAnnotationId,
} from "@/Blueprint/utils/annotation-canvas";
import { selectionWashFor } from "@/Blueprint/utils/annotation-targets";
import type { CogniteOrnate } from "@/ornate/ornate";
import {
  DIAGRAM_ANNOTATION_SELECTED_ATTR,
  HOVER_RESTORE_FILL_ATTR,
  SELECTION_RUNTIME_ATTRS,
} from "@/ornate/runtime-attrs";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import { applyLook, lookNameOf } from "@/ornate/utils/shape-look";
import type Konva from "konva";
import { collapseIndices, diffShapeTrees, tally } from "./compat-analysis";

/**
 * Checks that need 1.2.0-only modules. Kept apart from `compat-run.ts` so the core of the harness
 * also runs against the 1.1.0 code.
 */

const LOOK = {
  name: "compat-outline",
  attrs: {
    stroke: "#d46ce3",
    strokeWidth: 3,
    strokeScaleEnabled: false,
    fill: "transparent",
    cornerRadius: 4,
    opacity: 1,
    // Like linked drawings' looks: hover / selection wash state belongs to the look.
    ...Object.fromEntries(SELECTION_RUNTIME_ATTRS.map((key) => [key, undefined])),
    _diagramAnnotationHoverBound: undefined,
  },
} as const;

export type PaintCheck = {
  /** Nodes that were given a look, rule paint and the hover wash. */
  painted: number;
  /** Shapes whose export changed because of that (must be 0). */
  changedShapes: number;
  signatures: Record<string, number>;
};

/** Konva's default `strokeWidth`; `toObject` leaves it out, a saved look's base writes it. */
const KONVA_DEFAULT_STROKE_WIDTH = 2;

/**
 * A stored box with an explicit width of 2 (older builds wrote it) loads the same as one without
 * one. A look puts its saved width back as the explicit 2, the plain export omits it: same
 * blueprint, so the check compares both without that width.
 */
export function withoutDefaultStrokeWidth<T>(node: T): T {
  if (Array.isArray(node)) return node.map(withoutDefaultStrokeWidth) as T;
  if (!node || typeof node !== "object") return node;
  const { attrs, children, ...rest } = node as {
    attrs?: Record<string, unknown>;
    children?: unknown[];
  };
  const next: Record<string, unknown> = { ...rest };
  if (attrs) {
    const { strokeWidth, ...otherAttrs } = attrs;
    next.attrs = strokeWidth === KONVA_DEFAULT_STROKE_WIDTH ? otherAttrs : attrs;
  }
  if (children) next.children = children.map(withoutDefaultStrokeWidth);
  return next as T;
}

/**
 * Looks, rule paint and the hover wash must never reach a save: paint every drawing, export again
 * and compare with the export taken before.
 */
export function checkPaintNeverSaved(ornate: CogniteOrnate): PaintCheck {
  const before = ornate.export();
  let painted = 0;
  for (const node of ornate.layers.main.find(
    (candidate: Konva.Node) => candidate.attrs.name === "drawing" && candidate.attrs.type === "RECT"
  )) {
    // A drawing that already wears a look (a linked one) keeps it; rules paint on top of it.
    if (!lookNameOf(node)) applyLook(node, LOOK);
    if (!node.attrs._originalAttrs) {
      node.attrs._originalAttrs = {
        // The raw attrs, like the product's paint base: getAttr answers Konva's default width (2)
        // for a stored box without one, which would write a width the save never had.
        fill: node.attrs.fill,
        stroke: node.attrs.stroke,
        strokeWidth: node.attrs.strokeWidth,
        opacity: 1,
      };
    }
    node.setAttr("fill", "rgba(255, 0, 0, 0.25)");
    node.setAttr("_diagramAnnotationHoverBound", true);
    node.setAttr(HOVER_RESTORE_FILL_ATTR, "rgba(255, 0, 0, 0.25)");
    node.setAttr(DIAGRAM_ANNOTATION_SELECTED_ATTR, true);
    // Whichever wash the shape's link would give it.
    node.setAttr("fill", selectionWashFor(node.attrs) ?? ANNOTATION_HOVER_FILL);
    painted += 1;
  }
  const after = ornate.export();
  const diffs = diffShapeTrees(
    withoutDefaultStrokeWidth(before) as never,
    withoutDefaultStrokeWidth(after) as never
  );
  return {
    painted,
    changedShapes: diffs.length,
    signatures: tally(
      diffs.flatMap((d) =>
        d.diffs.length > 0 ? d.diffs.map((x) => collapseIndices(x.path)) : [d.kind]
      )
    ),
  };
}

export type AnnotationCheck = {
  sheets: number;
  boxes: number;
  boxesWithRecord: number;
  boxesWithoutRecord: number;
  /** Reported as Moved (must be 0). */
  moved: number;
  /** Reported as Asset changed (must be 0). */
  assetChanged: number;
  /** Reported as Removed or Added although CDF was derived from the boxes (must be 0). */
  addedOrRemoved: number;
};

/**
 * The Updates tab compares each sheet's diagram boxes with CDF. Here CDF is derived from the boxes
 * themselves, so nothing may be reported: a box without an annotation record must never show up as
 * Moved or Asset changed.
 */
export function checkAnnotationDiffs(ornate: CogniteOrnate): AnnotationCheck {
  const result: AnnotationCheck = {
    sheets: 0,
    boxes: 0,
    boxesWithRecord: 0,
    boxesWithoutRecord: 0,
    moved: 0,
    assetChanged: 0,
    addedOrRemoved: 0,
  };
  const main = ornate.layers.main;
  const boxesBySheet = indexDiagramBoxesBySheet(main);
  const canvasIds = canvasNodeIds(main);
  for (const sheet of listBlueprintSheets(ornate)) {
    result.sheets += 1;
    const boxes = boxesBySheet.get(sheet.id) ?? [];
    const page = sheetPage(sheet.node);
    const annotations: OrnateFileAnnotation[] = [];
    for (const box of boxes) {
      result.boxes += 1;
      const recordedBox = readAnnotationBox(box);
      const recordedAsset = readAnnotationAsset(box);
      if (recordedBox || recordedAsset) result.boxesWithRecord += 1;
      else result.boxesWithoutRecord += 1;
      const edgeId = boxEdgeId(box, sheet.id);
      if (!edgeId) continue;
      const [x, y, width, height] = recordedBox ?? [0.5, 0.5, 0.1, 0.1];
      const asset =
        recordedAsset?.externalId ?? String(box.getAttr("coreAssetExternalId") ?? "") ?? "";
      const space = recordedAsset?.space ?? String(box.getAttr("coreAssetSpace") ?? "");
      annotations.push({
        id: canonicalDiagramAnnotationId(edgeId, sheet.id),
        x,
        y,
        width,
        height,
        resourceType: "asset",
        metadata: {
          page,
          assetExternalId: asset || "derived-from-box",
          ...(space ? { assetSpace: space } : {}),
        },
      } as OrnateFileAnnotation);
    }
    const diff = diffSheetAnnotations({
      sheet: sheet.node,
      annotations,
      boxes,
      suppressed: new Set<string>(),
      canvasIds,
    });
    result.moved += diff.moved.length;
    result.assetChanged += diff.assetChanged.length;
    result.addedOrRemoved += diff.added.length + diff.removed.length;
  }
  return result;
}

export type DrawCheck = { errors: number; messages: Record<string, number> };

/**
 * Draws the scene and the hit graph of every layer. A shape whose draw function throws (a custom
 * hit function that does not fit its shape type) breaks drawing for the whole layer in a browser.
 */
export function checkCanvasDraws(ornate: CogniteOrnate): DrawCheck {
  const messages: string[] = [];
  for (const layer of ornate.stage.getLayers()) {
    try {
      layer.draw();
      layer.drawHit();
    } catch (error) {
      messages.push(
        error instanceof Error ? `${error.name}: ${error.message}`.slice(0, 80) : "error"
      );
    }
  }
  return { errors: messages.length, messages: tally(messages) };
}
