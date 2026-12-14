import type { OrnateShapeType } from "@/ornate/shapes";
import type Konva from "konva";

import type { CdfResource } from "./types";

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

/** Konva attrs → Cognite resource for Fusion deep link (priority: asset → time series → file). */
export function cdfResourceFromAttrs(
  attrs: Record<string, unknown> | undefined
): CdfResource | null {
  if (!attrs) return null;
  const trim = (v: unknown) => {
    if (v == null) return undefined;
    const s = String(v).trim();
    return s !== "" ? s : undefined;
  };
  const assetExternalId = trim(attrs.coreAssetExternalId);
  if (assetExternalId) {
    const assetSpace = trim(attrs.coreAssetSpace);
    return {
      type: "asset",
      externalId: assetExternalId,
      ...(assetSpace ? { space: assetSpace } : {}),
    };
  }
  const tsExternalId = trim(attrs.coreTimeseriesExternalId);
  if (tsExternalId) {
    const tsSpace = trim(attrs.coreTimeseriesSpace);
    return {
      type: "timeSeries",
      externalId: tsExternalId,
      ...(tsSpace ? { space: tsSpace } : {}),
    };
  }
  const fileRef = attrs.fileReference as { externalId?: unknown; space?: unknown } | undefined;
  if (fileRef?.externalId) {
    const fileExternalId = trim(fileRef.externalId);
    const fileSpace = trim(fileRef.space);
    if (fileExternalId) {
      return {
        type: "file",
        externalId: fileExternalId,
        ...(fileSpace ? { space: fileSpace } : {}),
      };
    }
  }
  const coreFileExternalId = trim(attrs.coreFileExternalId);
  if (coreFileExternalId) {
    const fileSpace = trim(attrs.coreFileSpace);
    return {
      type: "file",
      externalId: coreFileExternalId,
      ...(fileSpace ? { space: fileSpace } : {}),
    };
  }
  return null;
}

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
