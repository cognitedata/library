import { syncLinkedShapeLooks } from "@/Blueprint/utils/annotation-canvas";
import type Konva from "konva";
import cloneDeep from "lodash/cloneDeep";
import { v4 as uuid } from "uuid";

import { drawingWrapperId } from "../drawing-wrapper";
import type { CogniteOrnate, OrnateShapeObject } from "../ornate";
import { isFileUrlDragNode } from "./cascade";

/**
 * Canvas clipboard.
 *
 * Copy stores *serialized* copies (same data as a save), not live Konva nodes, so deleting or
 * editing the originals afterwards never changes what gets pasted.
 */

type ClipboardPayload = {
  items: OrnateShapeObject[];
  /** Top-left of the copied items in layer coordinates. */
  origin: { x: number; y: number };
  pasteCount: number;
  /** Cut removed the originals, so the first paste restores them exactly where they were. */
  firstPasteInPlace: boolean;
};

/** Screen-pixel step each paste moves from the originals when no pointer position is given. */
export const PASTE_OFFSET_PX = 20;

/** Diagram-annotation identity / runtime attrs that must not survive a copy. */
const STRIPPED_ATTRS = [
  "locked",
  "zOrder",
  "draggable",
  "visible",
  "listening",
  "suppressedDiagramAnnotationIds",
] as const;

let clipboard: ClipboardPayload | undefined;

export function hasClipboardContent(): boolean {
  return clipboard !== undefined && clipboard.items.length > 0;
}

export function clearClipboard(): void {
  clipboard = undefined;
}

type Attrs = Record<string, unknown>;

function attrsOf(obj: OrnateShapeObject): Attrs {
  return (obj.attrs ?? {}) as Attrs;
}

/** Top-level nodes to copy: the selection (minus nodes nested in other selected nodes) + doc wrappers. */
function collectCopyTargets(
  ornate: Pick<CogniteOrnate, "groups" | "layers">,
  nodes: readonly Konva.Node[]
): Konva.Node[] {
  const selected = new Set(nodes);
  for (const node of nodes) {
    if (!isFileUrlDragNode(node)) continue;
    const wrapper = ornate.groups?.[node.id()];
    if (wrapper) selected.add(wrapper);
  }
  const targets: Konva.Node[] = [];
  const isNestedInSelected = (node: Konva.Node) => {
    let p = node.getParent();
    while (p) {
      if (selected.has(p)) return true;
      p = p.getParent();
    }
    return false;
  };
  for (const node of selected) {
    if (node.attrs.preventSerialize || isNestedInSelected(node)) continue;
    targets.push(node);
  }
  return targets;
}

/** Serialize `nodes` into the clipboard. Returns how many top-level items were stored. */
export function copyNodes(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  options: { fromCut?: boolean } = {}
): number {
  const targets = collectCopyTargets(ornate, nodes);
  if (targets.length === 0) return 0;
  const layer = ornate.layers.main;

  const items = ornate.exportNodes(targets).map((object, i) => {
    const node = targets[i];
    const copy = cloneDeep(object);
    // Nodes nested under a wrapper group are stored in layer space so they paste as standalone.
    if (node.getParent() !== layer) {
      const t = node.getAbsoluteTransform(layer).decompose();
      Object.assign(attrsOf(copy), {
        x: t.x,
        y: t.y,
        rotation: t.rotation,
        scaleX: t.scaleX,
        scaleY: t.scaleY,
      });
    }
    return copy;
  });

  const xs = items.map((o) => Number(attrsOf(o).x) || 0);
  const ys = items.map((o) => Number(attrsOf(o).y) || 0);
  clipboard = {
    items,
    origin: { x: Math.min(...xs), y: Math.min(...ys) },
    pasteCount: 0,
    firstPasteInPlace: options.fromCut === true,
  };
  return items.length;
}

function collectIds(obj: OrnateShapeObject, out: Set<string>): void {
  const id = attrsOf(obj).id;
  if (typeof id === "string" && id) out.add(id);
  for (const child of obj.children ?? []) collectIds(child, out);
}

/**
 * A copied document's tool wrapper gets the id derived from the *new* document id, so the copy's
 * drawings sit in their own wrapper (and a later save/undo can't confuse it with the original's).
 */
function mapWrapperIds(obj: OrnateShapeObject, idMap: Map<string, string>): void {
  const attrs = attrsOf(obj);
  const wraps = attrs.wrapsFileId;
  if (attrs.type === "GROUP" && typeof wraps === "string" && typeof attrs.id === "string") {
    const newDoc = idMap.get(wraps);
    if (newDoc) idMap.set(attrs.id, drawingWrapperId(newDoc));
  }
  for (const child of obj.children ?? []) mapWrapperIds(child, idMap);
}

/** Deep-copies `obj` giving every node a new id and dropping identity/runtime attrs. */
function remapObject(obj: OrnateShapeObject, idMap: Map<string, string>): OrnateShapeObject {
  const copy = cloneDeep(obj);
  const visit = (node: OrnateShapeObject, copiedHost = false) => {
    const attrs = attrsOf(node);
    const oldId = typeof attrs.id === "string" ? attrs.id : undefined;
    if (oldId) attrs.id = idMap.get(oldId) ?? oldId;
    // Page number identifies a diagram annotation's page; documents keep theirs.
    const stripped = attrs.type === "FILE_URL" ? STRIPPED_ATTRS : [...STRIPPED_ATTRS, "pageNumber"];
    const host = attrs.parentAssetShapeId ?? attrs.parentFileId ?? attrs.groupId;
    const keepLock = copiedHost || (typeof host === "string" && idMap.has(host));
    for (const key of stripped) {
      if (key !== "locked" || !keepLock) delete attrs[key];
    }
    for (const key of ["parentFileId", "parentAssetShapeId", "groupId"] as const) {
      const ref = attrs[key];
      if (typeof ref !== "string" || !ref) continue;
      const mapped = idMap.get(ref);
      if (mapped) attrs[key] = mapped;
      else delete attrs[key];
    }
    const wraps = attrs.wrapsFileId;
    if (typeof wraps === "string" && wraps) {
      const mapped = idMap.get(wraps);
      if (mapped) attrs.wrapsFileId = mapped;
      else Reflect.deleteProperty(attrs, "wrapsFileId");
    }
    for (const child of node.children ?? [])
      visit(child, keepLock || (typeof wraps === "string" && idMap.has(wraps)));
  };
  visit(copy);
  return copy;
}

export type PasteOptions = {
  /** Layer-space point for the top-left of the pasted items (pointer / right-click). */
  at?: { x: number; y: number };
};

/**
 * Paste the clipboard into the main layer. Pasted shapes get new ids, arrive unlocked and
 * unlinked from any diagram annotation, and are returned so callers can select them.
 * The caller records the history step.
 */
export function pasteClipboard(ornate: CogniteOrnate, options: PasteOptions = {}): Konva.Node[] {
  if (ornate.readOnly || !clipboard || clipboard.items.length === 0) return [];

  const oldIds = new Set<string>();
  for (const item of clipboard.items) collectIds(item, oldIds);
  const idMap = new Map<string, string>();
  for (const id of oldIds) idMap.set(id, uuid());
  for (const item of clipboard.items) mapWrapperIds(item, idMap);

  clipboard.pasteCount += 1;
  const scale = ornate.stage.scaleX() || 1;
  const steps = clipboard.pasteCount - (clipboard.firstPasteInPlace ? 1 : 0);
  const shift = options.at
    ? { x: options.at.x - clipboard.origin.x, y: options.at.y - clipboard.origin.y }
    : {
        x: (PASTE_OFFSET_PX * steps) / scale,
        y: (PASTE_OFFSET_PX * steps) / scale,
      };

  const objects = clipboard.items.map((item) => {
    const remapped = remapObject(item, idMap);
    const attrs = attrsOf(remapped);
    attrs.x = (Number(attrs.x) || 0) + shift.x;
    attrs.y = (Number(attrs.y) || 0) + shift.y;
    return remapped;
  });

  ornate.import(objects, { fileUrl: ornate.getFileUrlExplodeMerge() });

  const newIds = new Set(idMap.values());
  const imported = ornate.layers.main.getChildren().filter((n) => newIds.has(String(n.id())));
  // Copies keep their link; a pasted diagram box (its document stays behind) becomes a linked
  // drawing. Looks are never saved, so they go on again here.
  syncLinkedShapeLooks(imported);
  return imported.filter((n) => n.attrs.type !== "GROUP");
}

/** The pointer position in layer space when the pointer is over the canvas, else undefined. */
export function getPointerPositionOnCanvas(
  ornate: Pick<CogniteOrnate, "host" | "stage">
): { x: number; y: number } | undefined {
  const hovered = ornate.host?.matches?.(":hover") === true;
  if (!hovered) return undefined;
  const pos = ornate.stage.getRelativePointerPosition();
  return pos ?? undefined;
}
