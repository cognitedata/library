import Konva from "konva";

import type { CogniteOrnate } from "../ornate";

/** FILE_URL file card on canvas - match attrs.type or named group. */
export function isFileUrlDragNode(node: Konva.Node): boolean {
  return (
    node.attrs?.type === "FILE_URL" ||
    (node.getClassName() === "Group" && node.attrs?.name === "FILE_URL")
  );
}

/** True if `node` is a strict descendant of `ancestor` in the Konva parent chain. */
function isStrictDescendantOf(node: Konva.Node, ancestor: Konva.Node): boolean {
  let p: Konva.Node | null = node.getParent();
  while (p) {
    if (p === ancestor) {
      return true;
    }
    p = p.getParent();
  }
  return false;
}

/**
 * Diagram-linked overlays (`parentFileId`) can sit at any depth under the main layer.
 * Konva's `layer.find(fn)` is not reliable across versions; depth-first collect matches
 * FILE_URL drag cascade for exploded pages and nested groups.
 */
export function collectLinkedOverlaysForFileDrag(
  mainLayer: Konva.Layer,
  fileNode: Konva.Node,
  fileId: string,
  selectedIds: Set<string>,
  drawingWrapper: Konva.Group | undefined
): Konva.Node[] {
  const out: Konva.Node[] = [];

  const visit = (child: Konva.Node) => {
    if (child === fileNode) {
      return;
    }
    const pf = child.attrs?.parentFileId;
    if (pf === undefined || pf === null || String(pf) !== String(fileId)) {
      if (child instanceof Konva.Container) {
        child.getChildren().forEach(visit);
      }
      return;
    }
    if (selectedIds.has(child.id())) {
      return;
    }
    if (isStrictDescendantOf(child, fileNode)) {
      return;
    }
    if (
      drawingWrapper &&
      (child === drawingWrapper || isStrictDescendantOf(child, drawingWrapper))
    ) {
      return;
    }
    out.push(child);
    if (child instanceof Konva.Container) {
      child.getChildren().forEach(visit);
    }
  };

  mainLayer.getChildren().forEach(visit);
  return out;
}

export type FilePrevPosition = { x: number; y: number; scaleX: number; scaleY: number };

/**
 * Moves everything attached to a FILE_URL node after the node itself moved or was rescaled:
 * overlays linked via `parentFileId` and the tool drawing wrapper group. `prev` is where the
 * node was before this step. Shared by the transformer drag cascade and keyboard nudge.
 */
export function applyFileCascade(
  ornate: Pick<CogniteOrnate, "layers" | "groups">,
  node: Konva.Node,
  prev: FilePrevPosition,
  selectedNodes: readonly Konva.Node[]
): void {
  const mainLayer = ornate.layers?.main;
  if (!mainLayer) return;
  const fileId = node.id();
  const selectedIds = new Set(selectedNodes.map((n) => n.id()));

  const dx = node.x() - prev.x;
  const dy = node.y() - prev.y;
  const dScaleX = node.scaleX() - prev.scaleX;
  const dScaleY = node.scaleY() - prev.scaleY;
  if (dx === 0 && dy === 0 && dScaleX === 0 && dScaleY === 0) return;

  // Effective (rendered) dimensions before and after this step.
  const nodeW = (node as Konva.Group).width?.() ?? 0;
  const nodeH = (node as Konva.Group).height?.() ?? 0;
  const prevEffW = nodeW * prev.scaleX;
  const prevEffH = nodeH * prev.scaleY;
  const newEffW = nodeW * node.scaleX();
  const newEffH = nodeH * node.scaleY();
  const scaleChanged = newEffW !== prevEffW || newEffH !== prevEffH;

  // Walk all descendants of main, not only direct children: some persisted / grouped overlays sit
  // under intermediate Groups while still using parentFileId (exploded pages and DMS-flatten
  // paths). Skip (1) nodes under the dragged FILE_URL - their world position already follows the
  // file group; (2) nodes under the tool drawing wrapper - that wrapper is translated separately.
  const drawingWrapper = ornate.groups?.[fileId];

  const linkedOverlays = collectLinkedOverlaysForFileDrag(
    mainLayer,
    node,
    fileId,
    selectedIds,
    drawingWrapper
  );

  for (const child of linkedOverlays) {
    if (scaleChanged && prevEffW > 0 && prevEffH > 0) {
      // Proportional rescale: keep each child's position as a fixed fraction of the file's
      // effective dimensions, then update its size to match.
      const relX = child.x() - prev.x;
      const relY = child.y() - prev.y;
      child.x(node.x() + relX * (newEffW / prevEffW));
      child.y(node.y() + relY * (newEffH / prevEffH));
      child.width(child.width() * (newEffW / prevEffW));
      child.height(child.height() * (newEffH / prevEffH));
    } else {
      child.x(child.x() + dx);
      child.y(child.y() + dy);
    }
  }

  // Text / rect tools place drawings in ornate.groups[fileId] (nested under a wrapper Group),
  // not as siblings with parentFileId. Move that wrapper with the file and scale it so
  // user-drawn shapes inside resize proportionally.
  if (drawingWrapper && !selectedNodes.some((n) => n === drawingWrapper)) {
    if (scaleChanged && prevEffW > 0 && prevEffH > 0) {
      const wRelX = drawingWrapper.x() - prev.x;
      const wRelY = drawingWrapper.y() - prev.y;
      drawingWrapper.x(node.x() + wRelX * (newEffW / prevEffW));
      drawingWrapper.y(node.y() + wRelY * (newEffH / prevEffH));
      drawingWrapper.scaleX(node.scaleX());
      drawingWrapper.scaleY(node.scaleY());
    } else {
      drawingWrapper.x(drawingWrapper.x() + dx);
      drawingWrapper.y(drawingWrapper.y() + dy);
    }
  }
}
