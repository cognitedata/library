import { findKonvaNodeById } from "@/Blueprint/utils/rule-shape-keys";
import type { DirectRelation } from "@/utils/cdf/blueprint-types";
import Konva from "konva";

export type CommentLinkedResource = {
  externalId: string;
  space?: string;
  type: "asset" | "timeseries";
};

/**
 * What a commented shape pointed at. Stored on its comments (BlueprintComment v4) so they can be
 * found again after the shape or the blueprint is gone.
 */
export type CommentAnchor = {
  linkedResource?: CommentLinkedResource;
  /** CogniteFile instance of the sheet the shape is on. */
  sheetFile?: DirectRelation;
};

type ShapeNode = { attrs: Record<string, unknown>; parentId?: string };
type ShapeLookup = (id: string) => ShapeNode | undefined;

/** The parts of an exported shape (`OrnateShapeObject`, or a saved one) an anchor is read from. */
export type CommentAnchorShape = {
  id?: unknown;
  attrs?: object;
  children?: readonly CommentAnchorShape[];
};

/** Guards against attachment cycles in damaged data. */
const MAX_HOST_HOPS = 16;

function idText(value: unknown): string | undefined {
  if (typeof value !== "string" && typeof value !== "number") return undefined;
  const text = String(value).trim();
  return text.length > 0 ? text : undefined;
}

function linkedResourceOf(attrs: Record<string, unknown>): CommentLinkedResource | undefined {
  const timeseries = idText(attrs.coreTimeseriesExternalId);
  if (timeseries) {
    return { externalId: timeseries, space: idText(attrs.coreTimeseriesSpace), type: "timeseries" };
  }
  const asset = idText(attrs.coreAssetExternalId);
  if (asset) {
    return { externalId: asset, space: idText(attrs.coreAssetSpace), type: "asset" };
  }
  return undefined;
}

function fileReferenceOf(attrs: Record<string, unknown>): DirectRelation | undefined {
  const ref = attrs.fileReference;
  if (!ref || typeof ref !== "object") return undefined;
  const space = idText((ref as { space?: unknown }).space);
  const externalId = idText((ref as { externalId?: unknown }).externalId);
  return space && externalId ? { space, externalId } : undefined;
}

/** The sheet a shape is on: itself, its attachment host (as `getAttachmentHostId`), or an ancestor. */
function sheetFileOf(shapeId: string, lookup: ShapeLookup): DirectRelation | undefined {
  const visited = new Set<string>();
  let current: string | undefined = shapeId;
  while (current !== undefined && !visited.has(current) && visited.size < MAX_HOST_HOPS) {
    visited.add(current);
    const shape = lookup(current);
    if (!shape) return undefined;
    if (shape.attrs.type === "FILE_URL") return fileReferenceOf(shape.attrs);
    current =
      idText(shape.attrs.parentFileId) ??
      idText(shape.attrs.parentAssetShapeId) ??
      idText(shape.attrs.wrapsFileId) ??
      shape.parentId;
  }
  return undefined;
}

function anchorOf(shapeId: string, lookup: ShapeLookup): CommentAnchor | undefined {
  const shape = lookup(shapeId);
  if (!shape) return undefined;
  const linkedResource = linkedResourceOf(shape.attrs);
  const sheetFile = sheetFileOf(shapeId, lookup);
  return {
    ...(linkedResource ? { linkedResource } : {}),
    ...(sheetFile ? { sheetFile } : {}),
  };
}

export function hasCommentAnchor(anchor: CommentAnchor | undefined): anchor is CommentAnchor {
  return Boolean(anchor?.linkedResource || anchor?.sheetFile);
}

/** Anchors of the given shapes in an exported shape tree. Shapes not in the tree are left out. */
export function resolveCommentAnchors(
  shapes: readonly CommentAnchorShape[] | undefined,
  shapeIds: Iterable<string>
): Map<string, CommentAnchor> {
  const index = new Map<string, ShapeNode>();
  const visit = (nodes: readonly CommentAnchorShape[] | undefined, parentId?: string) => {
    for (const node of nodes ?? []) {
      const attrs = (node.attrs ?? {}) as Record<string, unknown>;
      const id = idText(attrs.id) ?? idText(node.id);
      if (id && !index.has(id)) index.set(id, { attrs, parentId });
      visit(node.children, id ?? parentId);
    }
  };
  visit(shapes);
  const anchors = new Map<string, CommentAnchor>();
  for (const shapeId of shapeIds) {
    const anchor = anchorOf(shapeId, (id) => index.get(id));
    if (anchor) anchors.set(shapeId, anchor);
  }
  return anchors;
}

/** Anchor of one shape on the live canvas, with its current links and attachments. */
export function resolveCommentAnchorOnCanvas(
  stage: Konva.Stage,
  shapeId: string
): CommentAnchor | undefined {
  return anchorOf(shapeId, (id) => {
    const node = findKonvaNodeById(stage, id);
    if (!node) return undefined;
    const parent = node.getParent();
    const parentId =
      parent && !(parent instanceof Konva.Layer)
        ? (idText(parent.attrs?.id) ?? idText(parent.id()))
        : undefined;
    return { attrs: node.attrs as Record<string, unknown>, parentId };
  });
}
