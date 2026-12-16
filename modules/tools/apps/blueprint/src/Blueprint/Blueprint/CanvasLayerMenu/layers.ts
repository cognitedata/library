import type Konva from "konva";

import { isDiagramAnnotationShape } from "@/Blueprint/utils/annotation-canvas";
import { isAssetAnnotationTarget } from "@/Blueprint/utils/annotation-targets";
import { isDiagramAnnotationDrawingNode } from "@/Blueprint/utils/relation-badge-from-cache";
import { isUserHidden, setUserHidden } from "@/ornate/visibility";

/** Show/hide categories, in menu order. */
export const CANVAS_LAYERS = [
  { key: "annotation", label: "Annotations" },
  { key: "timeseries", label: "Time series" },
  { key: "drawing", label: "Drawings" },
] as const;

export type CanvasLayerKey = (typeof CANVAS_LAYERS)[number]["key"];
export type CanvasLayerStatus = Record<CanvasLayerKey, boolean>;

export const ALL_LAYERS_VISIBLE: CanvasLayerStatus = {
  annotation: true,
  timeseries: true,
  drawing: true,
};

export const isTimeseriesDrawing = (node: Konva.Node): boolean =>
  Boolean(node.attrs?.coreTimeseriesExternalId);

/**
 * Diagram annotation rects on the main layer (or in-PDF preview rects), plus drawings and text
 * linked to an asset. Excludes time series boxes and shapes attached to assets via
 * parentAssetShapeId.
 */
export function isDiagramAnnotation(node: Konva.Node): boolean {
  if (node.name() === "annotation") return true;
  if (isTimeseriesDrawing(node)) return false;
  if (node.attrs?.parentAssetShapeId) return false;
  return (
    isAssetAnnotationTarget(node.attrs) ||
    isDiagramAnnotationDrawingNode(node) ||
    isDiagramAnnotationShape(node)
  );
}

/** Nodes that belong to one Show/hide category. */
export function getLayerNodes(stage: Konva.Stage, layer: CanvasLayerKey): Konva.Node[] {
  if (layer === "annotation") {
    const previews = stage.find(".annotation");
    const drawings = stage.find(".drawing");
    const diagramRects = drawings.filter(isDiagramAnnotation);
    return [...new Set([...previews, ...diagramRects])];
  }

  const drawings = [...stage.find(".drawing"), ...stage.find(".user-drawing")];
  const tsDrawings = drawings.filter(isTimeseriesDrawing);

  if (layer === "timeseries") {
    // Time series: the tag boxes plus anything decorating one (value text, rule tint).
    const hostIds = new Set(tsDrawings.map((n) => n.id()).filter(Boolean));
    const decorations = stage.find((n: Konva.Node) => {
      const host = n.attrs?.decorationOf;
      return typeof host === "string" && hostIds.has(host);
    });
    return [...new Set([...tsDrawings, ...decorations])];
  }

  // Drawings: .drawing and .user-drawing that are neither time series nor diagram annotations.
  // Never hide wrapper Groups themselves, so drawings inside can be hidden without affecting wrappers.
  const hostIds = new Set(tsDrawings.map((n) => n.id()).filter(Boolean));
  return drawings.filter((n) => {
    if (n.getType() === "Group" || n.attrs?.type === "GROUP" || n.attrs?.wrapsFileId) {
      return false;
    }
    if (isTimeseriesDrawing(n)) return false;
    const host = n.attrs?.decorationOf;
    if (typeof host === "string" && hostIds.has(host)) return false;
    if (isDiagramAnnotation(n)) return false;
    return true;
  });
}

/** Show or hide one category. Uses the user-hidden flag so viewport culling can't undo it. */
export function setLayerVisible(stage: Konva.Stage, layer: CanvasLayerKey, visible: boolean): void {
  for (const node of getLayerNodes(stage, layer)) {
    setUserHidden(node, !visible);
  }
  stage.batchDraw?.();
}

/**
 * Re-apply hidden categories to nodes that arrived after the toggle (annotation chunks, time
 * series boxes). Drawings are left out: a shape the user is drawing must stay visible.
 * Never un-hides anything. Returns true if any node was newly hidden.
 */
export function reapplyHiddenLayers(stage: Konva.Stage, layerStatus: CanvasLayerStatus): boolean {
  let changed = false;
  for (const { key } of CANVAS_LAYERS) {
    if (key !== "drawing" && !layerStatus[key]) {
      for (const node of getLayerNodes(stage, key)) {
        if (!isUserHidden(node)) {
          setUserHidden(node, true);
          changed = true;
        }
      }
    }
  }
  if (changed) {
    stage.batchDraw?.();
  }
  return changed;
}
