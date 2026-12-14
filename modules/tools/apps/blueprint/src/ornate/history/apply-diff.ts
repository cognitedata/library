import Konva from "konva";
import cloneDeep from "lodash/cloneDeep";

import { createLogger } from "@/utils/logger";

import { applyFileCascade, isFileUrlDragNode } from "../actions/cascade";
import { destroyDecorationsForHosts } from "../arrange/arrange";
import { drawingWrapperKey } from "../drawing-wrapper";
import { buildNodeIndex, isNodeFrozen } from "../lock/frozen";
import type { CogniteOrnate, OrnateShapeObject } from "../ornate";
import type { OrnateShapeConfig } from "../shapes";
import { markFileUrlForUndo } from "../shapes/file-url/file-url";
import { toKonva } from "../shapes/to-konva";
import { setZIndexClamped } from "../utils/z-index";

import type { NodeRec, SnapshotDiff } from "./snapshot-diff";
import { createKeyAllocator, layerParentKey, noteNonGroupId } from "./snapshot-diff";

const log = createLogger("canvas-history-apply");

export type LiveIndex = {
  byKey: Map<string, Konva.Node>;
  keyOf: Map<Konva.Node, string>;
};

/** Walk the live canvas with exactly the keying rules `buildSnapshot` uses. */
export function indexLiveNodes(ornate: CogniteOrnate): LiveIndex {
  const byKey = new Map<string, Konva.Node>();
  const keyOf = new Map<Konva.Node, string>();

  const nonGroupIds = new Set<string>();
  const note = (container: Konva.Container) => {
    container
      .getChildren()
      .filter((c) => !c.attrs.preventSerialize)
      .forEach((child) => {
        noteNonGroupId(nonGroupIds, child.attrs.id, child.attrs.type);
        if (child instanceof Konva.Container && child.attrs.type !== "FILE_URL") note(child);
      });
  };
  for (const layer of Object.values(ornate.layers)) note(layer);
  const allocateKey = createKeyAllocator(nonGroupIds);

  const walk = (container: Konva.Container, parentKey: string) => {
    const children = container.getChildren().filter((c) => !c.attrs.preventSerialize);
    children.forEach((child, i) => {
      const key = allocateKey(child.attrs.id, parentKey, i, child.getClassName(), child.attrs.type);
      byKey.set(key, child);
      keyOf.set(child, key);
      if (child instanceof Konva.Container && child.attrs.type !== "FILE_URL") {
        walk(child, key);
      }
    });
  };

  for (const [layerKey, layer] of Object.entries(ornate.layers)) {
    walk(layer, layerParentKey(layerKey));
  }
  return { byKey, keyOf };
}

function resolveParent(
  ornate: CogniteOrnate,
  live: LiveIndex,
  parentKey: string
): Konva.Container | undefined {
  if (parentKey.startsWith("layer:")) {
    return ornate.layers[parentKey.slice("layer:".length)];
  }
  const node = live.byKey.get(parentKey);
  return node instanceof Konva.Container ? node : undefined;
}

function depthOf(rec: NodeRec, recs: Map<string, NodeRec>): number {
  let depth = 0;
  let cur: NodeRec | undefined = rec;
  while (cur && recs.has(cur.parentKey) && depth < 100) {
    cur = recs.get(cur.parentKey);
    depth++;
  }
  return depth;
}

function createNode(ornate: CogniteOrnate, rec: NodeRec): Konva.Node | undefined {
  const obj: OrnateShapeObject = {
    attrs: cloneDeep(rec.attrs) as OrnateShapeConfig,
    className: rec.className,
    children: [],
  };
  try {
    return toKonva(obj, { fileUrl: ornate.getFileUrlExplodeMerge() });
  } catch (err) {
    // A document needs the Blueprint file hooks (`getFileUrlExplodeMerge`) to load its PDF again.
    // Failing loudly beats silently leaving the document out of the restored canvas.
    const level = rec.attrs.type === "FILE_URL" ? "error" : "warn";
    log[level]("Could not recreate node during undo/redo", rec.key, err);
    return undefined;
  }
}

/** Reorder `container` children so the keys in `target` appear in that relative order. */
function applyOrder(container: Konva.Container, target: string[], live: LiveIndex): void {
  const children = [...container.getChildren()];
  const present = [...new Set(target)].filter((k) => {
    const n = live.byKey.get(k);
    return n !== undefined && n.getParent() === container;
  });
  if (present.length < 2) return;
  const targetSet = new Set(present);
  const queue = present.map((k) => live.byKey.get(k) as Konva.Node);
  const desired = children.map((c) => {
    const k = live.keyOf.get(c);
    // Only the node that owns the key takes part: real canvases contain several nodes that share
    // a key (duplicate ids), and counting those would run the queue dry.
    return k !== undefined && targetSet.has(k) && live.byKey.get(k) === c
      ? (queue.shift() ?? c)
      : c;
  });
  desired.forEach((node, i) => {
    if (container.getChildren()[i] !== node) {
      setZIndexClamped(node, i);
    }
  });
}

/** Default: a document-hosted drawing that is neither user-made nor asset-linked. */
function isDiagramAnnotationRect(node: Konva.Node): boolean {
  const a = node.attrs;
  return a.name === "drawing" && !a.parentAssetShapeId && a.userGenerated !== true;
}

export type ApplyDiffOptions = {
  /** Which document-hosted nodes go away with their document (see `HistoryAdapter`). */
  isHydratedChild?: (node: Konva.Node) => boolean;
};

export type ApplyResult = {
  addedKeys: string[];
  removedKeys: string[];
  changedKeys: string[];
  /** Live nodes that were added or changed and still exist. */
  touchedNodes: Konva.Node[];
};

/** Apply `diff` forward onto the live canvas (three-way: only touched attrs are written). */
export function applyDiff(
  ornate: CogniteOrnate,
  diff: SnapshotDiff,
  options: ApplyDiffOptions = {}
): ApplyResult {
  const isHydratedChild = options.isHydratedChild ?? isDiagramAnnotationRect;
  const live = indexLiveNodes(ornate);
  const result: ApplyResult = { addedKeys: [], removedKeys: [], changedKeys: [], touchedNodes: [] };

  // Undoing the first attachment to a sheet removes its new wrapper. Keep the existing child
  // (and its listeners) alive until its previous parent is available below.
  for (const [key, change] of diff.nodes) {
    if (
      change.kind === "change" &&
      change.parent &&
      diff.nodes.get(change.parent.before)?.kind === "remove"
    ) {
      live.byKey.get(key)?.remove();
    }
  }

  // 1. Removals.
  const removedFileIds = new Set<string>();
  for (const [key, change] of diff.nodes) {
    if (change.kind !== "remove") continue;
    const node = live.byKey.get(key);
    if (!node) continue;
    if (node.attrs.type === "FILE_URL") removedFileIds.add(String(node.id()));
    if (node.attrs.type === "GROUP") {
      const groupKey = drawingWrapperKey(node);
      if (groupKey && ornate.groups[groupKey] === node) delete ornate.groups[groupKey];
    }
    destroyDecorationsForHosts(ornate, [node]);
    markFileUrlForUndo(node);
    node.destroy();
    live.byKey.delete(key);
    result.removedKeys.push(key);
  }

  // Diagram annotation rects hydrate asynchronously, so they are not in the diff when their
  // document is; they go away with the document so none are left orphaned. Only those: shapes
  // the user added or linked (time series, drawings, anything with its own host) are kept.
  if (removedFileIds.size > 0) {
    for (const [key, node] of [...live.byKey]) {
      if (diff.nodes.has(key) || !node.getStage()) continue;
      if (!isHydratedChild(node)) continue;
      const host = node.attrs.parentFileId;
      if (host !== undefined && removedFileIds.has(String(host))) {
        destroyDecorationsForHosts(ornate, [node]);
        node.destroy();
        live.byKey.delete(key);
        result.removedKeys.push(key);
      }
    }
  }

  // 1b. Replacements: the key now holds a different kind of shape.
  for (const [key, change] of diff.nodes) {
    if (change.kind !== "replace") continue;
    const old = live.byKey.get(key);
    const next = createNode(ornate, change.after);
    if (!next) continue;
    const parent = old?.getParent() ?? resolveParent(ornate, live, change.after.parentKey);
    const index = old ? old.zIndex() : undefined;
    if (old) {
      // Tracked children stay with their key; a document's own pixels are rebuilt, not moved.
      if (
        old instanceof Konva.Container &&
        next instanceof Konva.Container &&
        old.attrs.type !== "FILE_URL" &&
        next.attrs.type !== "FILE_URL"
      ) {
        for (const child of [...old.getChildren()]) next.add(child as Konva.Shape | Konva.Group);
      }
      if (old.attrs.type === "GROUP") {
        const oldKey = drawingWrapperKey(old);
        if (oldKey && ornate.groups[oldKey] === old) delete ornate.groups[oldKey];
      }
      old.destroy();
    }
    (parent ?? ornate.layers.main).add(next as Konva.Shape | Konva.Group);
    if (index !== undefined) setZIndexClamped(next, index);
    live.byKey.set(key, next);
    live.keyOf.set(next, key);
    if (next.attrs.type === "GROUP") {
      const groupKey = drawingWrapperKey(next);
      if (groupKey) ornate.groups[groupKey] = next as Konva.Group;
    }
    result.addedKeys.push(key);
  }

  // 2. Creations, parents first.
  const adds = new Map<string, NodeRec>();
  for (const [key, change] of diff.nodes) {
    if (change.kind === "add") adds.set(key, change.after);
  }
  const sortedAdds = [...adds.values()].sort((a, b) => depthOf(a, adds) - depthOf(b, adds));
  for (const rec of sortedAdds) {
    if (live.byKey.has(rec.key)) continue;
    const node = createNode(ornate, rec);
    if (!node) continue;
    const parent = resolveParent(ornate, live, rec.parentKey) ?? ornate.layers.main;
    parent.add(node as Konva.Shape | Konva.Group);
    live.byKey.set(rec.key, node);
    live.keyOf.set(node, rec.key);
    if (node.attrs.type === "GROUP") {
      const groupKey = drawingWrapperKey(node);
      if (groupKey) ornate.groups[groupKey] = node as Konva.Group;
    }
    result.addedKeys.push(rec.key);
  }

  // 3. Attribute / parent changes. A locked node (or anything attached to one) is never changed
  // by undo/redo, except to flip the lock itself.
  const filePrevPositions = new Map<
    Konva.Node,
    { x: number; y: number; scaleX: number; scaleY: number }
  >();
  for (const [key, change] of diff.nodes) {
    if (change.kind !== "change") continue;
    const node = live.byKey.get(key);
    if (!node || !isFileUrlDragNode(node)) continue;
    if (
      "x" in change.attrs ||
      "y" in change.attrs ||
      "scaleX" in change.attrs ||
      "scaleY" in change.attrs
    ) {
      filePrevPositions.set(node, {
        x: node.x(),
        y: node.y(),
        scaleX: node.scaleX(),
        scaleY: node.scaleY(),
      });
    }
  }

  const frozenIndex = buildNodeIndex(ornate);
  const movedSheetIds = new Set([...filePrevPositions.keys()].map((sheet) => sheet.id()));
  for (const [key, change] of diff.nodes) {
    if (change.kind !== "change") continue;
    const node = live.byKey.get(key);
    if (!node) continue;
    const hostChange = diff.nodes.get(String(node.attrs.parentAssetShapeId));
    const movedWithHost = hostChange?.kind === "change" && "parentFileId" in change.attrs;
    const movedWithSheet = movedSheetIds.has(node.attrs.parentFileId);
    if (
      !("locked" in change.attrs) &&
      !movedWithSheet &&
      !movedWithHost &&
      isNodeFrozen(node, frozenIndex)
    )
      continue;
    for (const [attr, v] of Object.entries(change.attrs)) {
      if (v.after === undefined) {
        node.setAttr(attr, undefined);
        delete node.attrs[attr];
      } else {
        node.setAttr(attr, cloneDeep(v.after));
      }
    }
    if (change.parent) {
      const parent = resolveParent(ornate, live, change.parent.after);
      if (parent && node.getParent() !== parent) {
        parent.add(node as Konva.Shape | Konva.Group);
      }
    }
    result.changedKeys.push(key);
  }

  if (filePrevPositions.size > 0) {
    const skipNodes: Konva.Node[] = [];
    for (const key of diff.nodes.keys()) {
      const n = live.byKey.get(key);
      if (n) skipNodes.push(n);
    }
    for (const [node, prev] of filePrevPositions) {
      applyFileCascade(ornate, node, prev, skipNodes);
    }
  }

  // 4. Draw order.
  for (const [parentKey, order] of diff.order) {
    const container = resolveParent(ornate, live, parentKey);
    if (!container) continue;
    try {
      applyOrder(container, order.after, live);
    } catch (err) {
      // Draw order is cosmetic; it must never make the whole step fail and wipe the history.
      log.warn("Could not restore draw order during undo/redo", parentKey, err);
    }
  }

  for (const key of [...result.addedKeys, ...result.changedKeys]) {
    const node = live.byKey.get(key);
    if (node) result.touchedNodes.push(node);
  }

  for (const layer of Object.values(ornate.layers)) {
    layer.batchDraw();
  }
  return result;
}
