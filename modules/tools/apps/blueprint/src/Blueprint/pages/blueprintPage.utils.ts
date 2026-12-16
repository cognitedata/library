import type { CogniteOrnate } from "@/ornate";
import { flattenOrnateExport } from "@/ornate";
import type { OrnateShapeObject } from "@/ornate/ornate";
import type { OrnateFileURLConfig } from "@/ornate/shapes/file-url/file-url";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { createLogger } from "@/utils/logger";
import Konva from "konva";

const log = createLogger("BlueprintPage");

/** Minimal FILE_URL attrs validated for annotation prefetch (instances.query only needs id + fileReference). */
export function isFileURLAttrsForAnnotations(attrs: Record<string, unknown>): attrs is Record<
  string,
  unknown
> & {
  id: string;
  type: "FILE_URL";
  fileReference: InstanceReference;
} {
  if (attrs.type !== "FILE_URL") return false;
  if (typeof attrs.id !== "string") return false;
  const fr = attrs.fileReference;
  if (fr === null || typeof fr !== "object") return false;
  const space = (fr as { space?: unknown }).space;
  const externalId = (fr as { externalId?: unknown }).externalId;
  return typeof space === "string" && typeof externalId === "string";
}

export function ornateAttrsToAnnotationFileURLConfig(
  attrs: Record<string, unknown>
): OrnateFileURLConfig | null {
  if (!isFileURLAttrsForAnnotations(attrs)) return null;
  return {
    id: attrs.id,
    type: "FILE_URL",
    fileReference: attrs.fileReference,
    getURLFunc: async (_config: OrnateFileURLConfig) => "",
  };
}

/** Run async tasks with bounded concurrency (used for annotation prefetch during load). */
export async function runPooled<T, R>(
  items: T[],
  concurrency: number,
  task: (item: T) => Promise<R>
): Promise<R[]> {
  if (items.length === 0) return [];
  const results: R[] = new Array(items.length);
  const limit = Math.max(1, Math.min(concurrency, items.length));
  let next = 0;
  await Promise.all(
    Array.from({ length: limit }, async () => {
      for (;;) {
        const i = next++;
        if (i >= items.length) break;
        results[i] = await task(items[i]);
      }
    })
  );
  return results;
}

export type CanvasAssetShape = {
  shapeId: string;
  assetExternalId: string;
  assetSpace?: string;
  assetName?: string;
};

/** Deduped asset shapes from ornate export for populate-timeseries modal. */
export function collectCanvasAssetShapes(
  source: OrnateShapeObject[] | undefined
): CanvasAssetShape[] {
  const seen = new Set<string>();
  const result: CanvasAssetShape[] = [];
  for (const n of flattenOrnateExport(source)) {
    const externalId = n.attrs?.coreAssetExternalId;
    if (!externalId || seen.has(String(externalId))) continue;
    seen.add(String(externalId));
    result.push({
      shapeId: String(n.attrs.id ?? ""),
      assetExternalId: String(externalId),
      assetSpace: n.attrs.coreAssetSpace ? String(n.attrs.coreAssetSpace) : undefined,
      assetName: n.attrs.coreAssetName ? String(n.attrs.coreAssetName) : undefined,
    });
  }
  return result.filter((s) => s.shapeId.length > 0);
}

/** Dev aid: log any drawable nodes missing attrs.type (matches OrnateTransformer selection rules). */
export function warnIfShapesMissingTypeAfterLoad(viewer: CogniteOrnate) {
  const walk = (node: Konva.Node) => {
    if (node.attrs?.preventSerialize) return;
    const cls = node.getClassName();
    if (cls === "Transformer") return;
    const t = node.attrs?.type;
    const fileUrlGroupFallback = cls === "Group" && node.attrs?.name === "FILE_URL";
    if (!t && !fileUrlGroupFallback) {
      log.warn("Shape missing attrs.type after load:", node.id(), cls);
    }
    if (node instanceof Konva.Container) {
      node.getChildren().forEach(walk);
    }
  };
  viewer.layers.main.getChildren().forEach(walk);
}
