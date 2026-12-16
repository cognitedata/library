import { findCanvasShapeIdForExternalId } from "@/Blueprint/agent/host/canvas-source-navigation";
import type { CogniteOrnate } from "@/ornate";
import { flattenOrnateExport } from "@/ornate/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import type { Node } from "konva/lib/Node";

type BlueprintShapeKind = "asset" | "timeseries" | "any";

const NAME_ATTRS: Record<BlueprintShapeKind, string[]> = {
  asset: ["coreAssetName"],
  timeseries: ["coreTimeseriesName"],
  any: ["coreAssetName", "coreTimeseriesName"],
};

/** The shape whose linked asset or time series is called `name` (agents often pass the tag). */
function findShapeIdByLinkedName(
  shapes: ReturnType<typeof flattenOrnateExport>,
  name: string,
  kind: BlueprintShapeKind
): string | undefined {
  const target = name.trim().toLowerCase();
  if (!target) return undefined;
  const shape = shapes.find(
    (s) =>
      s.attrs?.type !== "FILE_URL" &&
      NAME_ATTRS[kind].some((attr) => {
        const value = (s.attrs as Record<string, unknown> | undefined)?.[attr];
        return typeof value === "string" && value.trim().toLowerCase() === target;
      })
  );
  const id = shape?.attrs?.id;
  return id != null ? String(id) : undefined;
}

/**
 * Selects and zooms to the shape linked to an asset or time series, matched by externalId and
 * then by name; false when none is.
 */
export function navigateToBlueprintShape(
  viewer: CogniteOrnate,
  externalId: string,
  kind: BlueprintShapeKind
): boolean {
  const shapes = flattenOrnateExport(viewer.export());
  const shapeId =
    findCanvasShapeIdForExternalId(shapes, externalId, kind) ??
    findShapeIdByLinkedName(shapes, externalId, kind);
  if (!shapeId) return false;

  viewer.zoomToID(shapeId, { scale: 0.75 });
  const node = viewer.getNodeById(shapeId, { silent: true });
  if (node) viewer.transformer.setSelectedNodes([node as Node<OrnateShapeConfig>]);
  return true;
}
