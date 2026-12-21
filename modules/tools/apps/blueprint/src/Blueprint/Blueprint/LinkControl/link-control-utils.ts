import type { OrnateShapeType } from "@/ornate/shapes";
import type Konva from "konva";

/**
 * Shape types the selection toolbar offers Link on: every type the Link panel can act on. Drawings
 * and text take an asset or time series, images an asset, sheets only web links. A freehand path is
 * a LINE. Drawing wrappers (GROUP) are never selected on their own, so they stay out.
 */
export const LINK_ELIGIBLE_SHAPE_TYPES: OrnateShapeType[] = [
  "CIRCLE",
  "RECT",
  "LINE",
  "TEXT",
  "IMAGE",
  "FILE_URL",
];

export function isLinkEligibleKonvaNode(node: Konva.Node): boolean {
  const shapeType = node.attrs?.type as OrnateShapeType | undefined;
  if (shapeType != null && LINK_ELIGIBLE_SHAPE_TYPES.includes(shapeType)) {
    return true;
  }
  const attrs = node.attrs ?? {};
  return Boolean(
    attrs.coreAssetExternalId || attrs.coreTimeseriesExternalId || attrs.coreFileExternalId
  );
}
