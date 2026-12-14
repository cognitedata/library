import type { CogniteOrnate } from "@/ornate";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";
import Konva from "konva";

function findAttrsInExport(
  shapeId: string,
  nodes: OrnateShapeObject[] | undefined
): Record<string, unknown> | undefined {
  for (const n of flattenOrnateExport(nodes)) {
    const id = n.attrs?.id;
    if (id !== undefined && String(id) === shapeId) {
      return n.attrs as Record<string, unknown>;
    }
  }
  return undefined;
}

/** Depth-first search on live Konva layers (ids may live on attrs.id without matching node.id()). */
function findAttrsOnOrnateStage(
  ornate: CogniteOrnate | undefined,
  shapeId: string
): Record<string, unknown> | undefined {
  if (!ornate?.layers) return undefined;

  function walk(container: Konva.Container): Konva.Node | undefined {
    for (const child of container.getChildren()) {
      const node = child as Konva.Node;
      if (node.id() === shapeId || node.attrs?.id === shapeId) {
        return node;
      }
      if (child instanceof Konva.Container) {
        const found = walk(child);
        if (found) return found;
      }
    }
    return undefined;
  }

  for (const layer of Object.values(ornate.layers)) {
    const found = walk(layer);
    if (found) {
      return found.attrs as Record<string, unknown>;
    }
  }
  return undefined;
}

export function getShapeCommentAttrs(
  shapeId: string | null | undefined,
  ornateShapes: unknown[] | undefined,
  ornate?: CogniteOrnate | null
): Record<string, unknown> | undefined {
  if (!shapeId) return undefined;
  return (
    findAttrsInExport(shapeId, ornateShapes as OrnateShapeObject[] | undefined) ??
    findAttrsOnOrnateStage(ornate ?? undefined, shapeId)
  );
}

function truncate(s: string, max: number): string {
  return s.length > max ? `${s.slice(0, max - 1)}…` : s;
}

export type ShapeCommentResourceType =
  | "timeseries"
  | "asset"
  | "file"
  | "markup"
  | "text"
  | "unknown";

export type ShapeCommentResourceContext = {
  /** Display name (same semantics as getShapeCommentResourceLabel). */
  name: string;
  /** CDF external id when the anchor is an asset or time series. */
  externalId?: string;
  /** DMS instance space for asset / time series nodes (use with `instances.retrieve`). */
  instanceSpace?: string;
  resourceType: ShapeCommentResourceType;
  /** Optional FILE_URL hint from attrs (e.g. mime type) — not a CDF description. */
  fileHint?: string;
};

/**
 * Structured anchor context for a comment thread (name, CDF id when applicable, kind).
 * Use with CDF retrieve for asset / time series descriptions.
 */
export function getShapeCommentResourceContext(
  shapeId: string | null | undefined,
  ornateShapes: unknown[] | undefined,
  ornate?: CogniteOrnate | null
): ShapeCommentResourceContext {
  const empty: ShapeCommentResourceContext = { name: "", resourceType: "unknown" };
  if (!shapeId) return empty;

  const attrs = getShapeCommentAttrs(shapeId, ornateShapes, ornate);
  if (!attrs) return empty;

  const type = attrs.type as string | undefined;

  if (type === "FILE_URL") {
    const fn = attrs.fileName;
    const name = typeof fn === "string" && fn.trim() ? fn.trim() : "Document";
    const mime =
      typeof attrs.mimeType === "string" && attrs.mimeType.trim()
        ? attrs.mimeType.trim()
        : undefined;
    return {
      name,
      resourceType: "file",
      fileHint: mime,
    };
  }

  if (attrs.coreTimeseriesExternalId) {
    const ext = String(attrs.coreTimeseriesExternalId).trim();
    const nameAttr = attrs.coreTimeseriesName;
    const name =
      typeof nameAttr === "string" && nameAttr.trim() ? nameAttr.trim() : truncate(ext, 56);
    const rawSpace = attrs.coreTimeseriesSpace;
    const instanceSpace =
      typeof rawSpace === "string" && rawSpace.trim() ? rawSpace.trim() : undefined;
    return { name, externalId: ext || undefined, instanceSpace, resourceType: "timeseries" };
  }

  if (attrs.coreAssetExternalId) {
    const ext = String(attrs.coreAssetExternalId).trim();
    const nameAttr = attrs.coreAssetName;
    const name =
      typeof nameAttr === "string" && nameAttr.trim() ? nameAttr.trim() : truncate(ext, 56);
    const rawSpace = attrs.coreAssetSpace;
    const instanceSpace =
      typeof rawSpace === "string" && rawSpace.trim() ? rawSpace.trim() : undefined;
    return { name, externalId: ext || undefined, instanceSpace, resourceType: "asset" };
  }

  if (attrs.coreFileExternalId) {
    const ext = String(attrs.coreFileExternalId).trim();
    return { name: truncate(ext, 56), externalId: ext || undefined, resourceType: "file" };
  }

  const parentFileId = attrs.parentFileId;
  if (parentFileId !== undefined && parentFileId !== null) {
    const pid = String(parentFileId);
    const parentAttrs =
      findAttrsInExport(pid, ornateShapes as OrnateShapeObject[] | undefined) ??
      findAttrsOnOrnateStage(ornate ?? undefined, pid);
    if (parentAttrs?.type === "FILE_URL") {
      const fn = parentAttrs.fileName;
      const base = typeof fn === "string" && fn.trim() ? fn.trim() : "Document";
      return { name: `${base} · markup`, resourceType: "markup" };
    }
  }

  if (type === "TEXT" || attrs.name === "text") {
    const t = attrs.text;
    if (typeof t === "string" && t.trim()) {
      const one = t.trim().replace(/\s+/g, " ");
      return { name: truncate(one, 48), resourceType: "text" };
    }
  }

  if (attrs.name === "drawing" || type === "RECT" || type === "LINE" || type === "CIRCLE") {
    return { name: "Diagram markup", resourceType: "markup" };
  }

  return empty;
}

/**
 * Label for **rule alerts** on the sidebar: rules apply to **diagram / markup shapes**
 * (`.drawing` rects, P&ID overlays), not to the timeseries or asset display names stamped on those shapes.
 * Prefer `{parent PDF name} · markup` or `Diagram markup`, matching canvas semantics.
 */
export function getRuleAlertShapeLabel(
  shapeId: string,
  ornateShapes: unknown[] | undefined
): string {
  const nodes = ornateShapes as OrnateShapeObject[] | undefined;
  const attrs = findAttrsInExport(shapeId, nodes);
  if (!attrs) return shapeId;

  const rawName = typeof attrs.name === "string" ? attrs.name.trim() : "";
  const type = attrs.type as string | undefined;

  const isGeometricMarkup =
    type === "RECT" || type === "LINE" || type === "CIRCLE" || type === "PATH";

  /** TS/asset pills on the diagram still use `name: "drawing"` — alert copy should describe the markup anchor, not `coreTimeseriesName`. */
  const isDiagramRuleAnchor =
    rawName === "drawing" ||
    (isGeometricMarkup && !attrs.coreTimeseriesExternalId && !attrs.coreAssetExternalId);

  if (isDiagramRuleAnchor) {
    const parentFileId = attrs.parentFileId;
    if (parentFileId !== undefined && parentFileId !== null) {
      const pid = String(parentFileId);
      const parentAttrs = findAttrsInExport(pid, nodes);
      if (parentAttrs?.type === "FILE_URL") {
        const fn = parentAttrs.fileName;
        const base = typeof fn === "string" && fn.trim() ? fn.trim() : "Document";
        return `${base} · markup`;
      }
    }
    return "Diagram markup";
  }

  return getShapeCommentResourceLabel(shapeId, ornateShapes);
}

/**
 * Human-readable label for the resource a comment thread is anchored to
 * (file name, asset / TS display name, text snippet, parent file for markup, etc.).
 */
export function getShapeCommentResourceLabel(
  shapeId: string | null | undefined,
  ornateShapes: unknown[] | undefined,
  ornate?: CogniteOrnate | null
): string {
  const { name } = getShapeCommentResourceContext(shapeId, ornateShapes, ornate);
  return name;
}
