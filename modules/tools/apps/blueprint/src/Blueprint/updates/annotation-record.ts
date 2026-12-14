import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import type Konva from "konva";

/**
 * What CDF's annotation said when a diagram box was last placed from it. A check compares CDF with
 * this record, never with where the box is or what it links now, so the user's own edits are never
 * reported as updates. Optional: boxes placed before the record existed are never reported as moved
 * or re-linked.
 */

/** The annotation's page-normalized `[x, y, width, height]`. */
export const ANNOTATION_BOX_ATTR = "coreAnnotationBox";
/** The asset the annotation linked, as `{ space, externalId }` (space when known). */
export const ANNOTATION_ASSET_ATTR = "coreAnnotationAsset";

export type AnnotationBoxRecord = [x: number, y: number, width: number, height: number];
export type AnnotationAssetRecord = { space?: string; externalId: string };

type AnnotationGeometry = Pick<OrnateFileAnnotation, "x" | "y" | "width" | "height">;

const text = (value: unknown) =>
  value === undefined || value === null ? "" : String(value).trim();

const assetRecord = (externalId: string, space: string): AnnotationAssetRecord =>
  space ? { space, externalId } : { externalId };

export function annotationAssetOf(
  annotation: Pick<OrnateFileAnnotation, "metadata">
): AnnotationAssetRecord | undefined {
  const externalId = text(annotation.metadata?.assetExternalId);
  return externalId ? assetRecord(externalId, text(annotation.metadata?.assetSpace)) : undefined;
}

/** The asset the box links now (the user may have changed it). */
export function linkedAssetOf(box: Konva.Node): AnnotationAssetRecord | undefined {
  const externalId = text(box.getAttr("coreAssetExternalId"));
  return externalId ? assetRecord(externalId, text(box.getAttr("coreAssetSpace"))) : undefined;
}

/** The same asset node: same external id, and the same space when both are known. */
export function sameAsset(
  a: AnnotationAssetRecord | undefined,
  b: AnnotationAssetRecord | undefined
): boolean {
  if (!a || !b) return a === b;
  return a.externalId === b.externalId && (!a.space || !b.space || a.space === b.space);
}

export function recordAnnotationBox(box: Konva.Node, annotation: AnnotationGeometry): void {
  const record: AnnotationBoxRecord = [
    annotation.x,
    annotation.y,
    annotation.width,
    annotation.height,
  ];
  box.setAttr(ANNOTATION_BOX_ATTR, record);
}

export function recordAnnotationAsset(
  box: Konva.Node,
  annotation: Pick<OrnateFileAnnotation, "metadata">
): void {
  const asset = annotationAssetOf(annotation);
  if (asset) box.setAttr(ANNOTATION_ASSET_ATTR, asset);
}

/** Records both, for a box placed from `annotation`. */
export function recordAnnotation(
  box: Konva.Node,
  annotation: AnnotationGeometry & Pick<OrnateFileAnnotation, "metadata">
): void {
  recordAnnotationBox(box, annotation);
  recordAnnotationAsset(box, annotation);
}

/**
 * Hydration: records the annotation a box was just created from and placed over. Its preview is the
 * annotation scaled to the page content, and its link was stamped from the annotation a moment ago.
 */
export function recordAnnotationPlacement(box: Konva.Node, preview: Konva.Node): void {
  const page = preview.getParent();
  const pageWidth = page?.width() ?? 0;
  const pageHeight = page?.height() ?? 0;
  if (!(pageWidth > 0) || !(pageHeight > 0)) return;
  recordAnnotationBox(box, {
    x: preview.x() / pageWidth,
    y: preview.y() / pageHeight,
    width: preview.width() / pageWidth,
    height: preview.height() / pageHeight,
  });
  const asset = linkedAssetOf(box);
  if (asset) box.setAttr(ANNOTATION_ASSET_ATTR, asset);
}

/** The recorded bbox, or undefined for a box without a (readable) record. */
export function readAnnotationBox(box: Konva.Node): AnnotationBoxRecord | undefined {
  const value: unknown = box.getAttr(ANNOTATION_BOX_ATTR);
  if (!Array.isArray(value) || value.length !== 4) return undefined;
  const numbers = value.map((n: unknown) => (typeof n === "number" ? n : Number.NaN));
  if (!numbers.every(Number.isFinite)) return undefined;
  return [numbers[0], numbers[1], numbers[2], numbers[3]];
}

/** The recorded asset, or undefined for a box without a (readable) record. */
export function readAnnotationAsset(box: Konva.Node): AnnotationAssetRecord | undefined {
  const value: unknown = box.getAttr(ANNOTATION_ASSET_ATTR);
  if (typeof value !== "object" || value === null || !("externalId" in value)) return undefined;
  const externalId = text(value.externalId);
  if (!externalId) return undefined;
  return assetRecord(externalId, "space" in value ? text(value.space) : "");
}
