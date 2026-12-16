import type Konva from "konva";

import { buildNodeIndex, partitionFrozen } from "../lock/frozen";
import type { CogniteOrnate } from "../ornate";
import { isUserHidden } from "../visibility";

import { applyFileCascade, isFileUrlDragNode } from "./cascade";

/**
 * Move `nodes` by a screen-pixel delta (zoom-relative). Files carry their overlays and drawing
 * wrapper through the same cascade as dragging. Locked (frozen) and hidden shapes are skipped.
 * Returns the nodes that moved; the caller records the history step.
 */
export function nudgeNodes(
  ornate: CogniteOrnate,
  nodes: readonly Konva.Node[],
  screenDx: number,
  screenDy: number
): Konva.Node[] {
  if (ornate.readOnly) return [];
  const index = buildNodeIndex(ornate);
  const { movable } = partitionFrozen(
    nodes.filter((n) => !isUserHidden(n)),
    index
  );
  if (movable.length === 0) return [];

  const stageScale = ornate.stage.scaleX() || 1;
  for (const node of movable) {
    // Screen px -> the node's own coordinate space (parents may be scaled, e.g. tool wrappers).
    const parentScale = node.getParent()?.getAbsoluteScale() ?? { x: stageScale, y: stageScale };
    const prev = { x: node.x(), y: node.y(), scaleX: node.scaleX(), scaleY: node.scaleY() };
    node.x(prev.x + screenDx / (parentScale.x || 1));
    node.y(prev.y + screenDy / (parentScale.y || 1));
    if (isFileUrlDragNode(node)) applyFileCascade(ornate, node, prev, movable);
  }

  ornate.transformer.forceUpdate();
  ornate.layers.main.batchDraw();
  ornate.transformer.fire("nodes-update");
  return movable;
}
