import type Konva from "konva";

import { resourceUsageKey } from "@/Blueprint/ResourceAutoComplete/ResourceAutoComplete";
import type { ResourceUsage } from "@/Blueprint/ResourceAutoComplete/ResourceAutoComplete";
import type { ManualLinkKind } from "@/Blueprint/utils/annotation-targets";
import { attachmentSheet, buildNodeIndex } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";

const LINK_ATTRS = {
  asset: { externalId: "coreAssetExternalId", space: "coreAssetSpace" },
  timeseries: { externalId: "coreTimeseriesExternalId", space: "coreTimeseriesSpace" },
} as const;

const textAttr = (node: Konva.Node, attr: string) => {
  const value: unknown = node.attrs[attr];
  return typeof value === "string" || typeof value === "number" ? String(value).trim() : "";
};

const pageOf = (node: Konva.Node): number | undefined => {
  const page = Number(node.attrs.pageNumber);
  return Number.isFinite(page) ? page : undefined;
};

/** Two shapes of a multi-page document are on different sheets when their pages differ. */
const samePage = (a: Konva.Node, b: Konva.Node) => {
  const pageA = pageOf(a);
  const pageB = pageOf(b);
  return pageA === undefined || pageB === undefined || pageA === pageB;
};

const ANNOTATION_RESOURCE = {
  asset: { type: "asset", externalId: "assetExternalId", space: "assetSpace" },
  timeseries: { type: "timeseries", externalId: "timeseriesExternalId", space: "timeseriesSpace" },
} as const;

/** Adds what diagram annotations (also of sheets not opened yet) are tagged with to `onBlueprint`. */
function addAnnotationTags(
  onBlueprint: Set<string>,
  annotations: readonly OrnateFileAnnotation[],
  kind: ManualLinkKind
) {
  const attrs = ANNOTATION_RESOURCE[kind];
  for (const annotation of annotations) {
    if (annotation.metadata?.status === "rejected") continue;
    if (annotation.resourceType?.toLowerCase() !== attrs.type) continue;
    const metadata: Record<string, unknown> = annotation.metadata ?? {};
    const externalId = metadata[attrs.externalId];
    if (typeof externalId !== "string" || !externalId.trim()) continue;
    const space = metadata[attrs.space];
    onBlueprint.add(
      resourceUsageKey(typeof space === "string" ? space.trim() : "", externalId.trim())
    );
  }
}

/**
 * The assets (or time series) the blueprint's shapes are already linked to, for the link search:
 * `onBlueprint` for every shape, `onSheet` for the shapes on the same sheet (and page) as `node`.
 */
export function collectLinkUsage(
  ornate: CogniteOrnate,
  node: Konva.Node,
  kind: ManualLinkKind,
  annotations: readonly OrnateFileAnnotation[] = []
): ResourceUsage {
  return scanLinkUsage(ornate, kind, annotations, node);
}

/** Like `collectLinkUsage` for a picker with no shape in context: `onSheet` stays empty. */
export function collectBlueprintLinkUsage(
  ornate: CogniteOrnate,
  kind: ManualLinkKind,
  annotations: readonly OrnateFileAnnotation[] = []
): ResourceUsage {
  return scanLinkUsage(ornate, kind, annotations);
}

function scanLinkUsage(
  ornate: CogniteOrnate,
  kind: ManualLinkKind,
  annotations: readonly OrnateFileAnnotation[],
  node?: Konva.Node
): ResourceUsage {
  const attrs = LINK_ATTRS[kind];
  const onSheet = new Set<string>();
  const onBlueprint = new Set<string>();
  const used = ornate.layers.main.find(
    (candidate: Konva.Node) =>
      !candidate.attrs.preventSerialize && !!candidate.attrs[attrs.externalId]
  );
  addAnnotationTags(onBlueprint, annotations, kind);
  if (used.length === 0) return { onSheet, onBlueprint };
  const index = node ? buildNodeIndex(ornate) : undefined;
  const home = node && index ? attachmentSheet(node, index) : undefined;
  for (const shape of used) {
    const key = resourceUsageKey(textAttr(shape, attrs.space), textAttr(shape, attrs.externalId));
    onBlueprint.add(key);
    if (!node || !index || !home) continue;
    const sheet = attachmentSheet(shape, index);
    if (sheet === home && samePage(node, shape)) onSheet.add(key);
  }
  return { onSheet, onBlueprint };
}
