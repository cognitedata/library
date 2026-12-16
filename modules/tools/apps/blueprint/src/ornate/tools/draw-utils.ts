import type Konva from "konva";

import type { CogniteOrnate } from "../ornate";

/** A click shorter than this on screen is an accidental click, not a shape. */
export const MIN_DRAW_SCREEN_PX = 4;

/**
 * A rectangle that is kept is at least this thick on screen, so a nearly flat drag can't leave a
 * box only 1 unit tall that is impossible to see or pick at normal zoom.
 */
export const MIN_DRAW_SHORT_SIDE_SCREEN_PX = 2;

/** Convert a length in canvas units to screen pixels at the current zoom. */
export function toScreenPx(ornate: Pick<CogniteOrnate, "stage">, units: number): number {
  const scale = Math.abs(ornate.stage.scaleX?.() ?? 1) || 1;
  return units * scale;
}

/** The shortest side a drawn rectangle may have, in canvas units at the current zoom (at least 1). */
export function minDrawnSide(ornate: Pick<CogniteOrnate, "stage">): number {
  return Math.max(1, MIN_DRAW_SHORT_SIDE_SCREEN_PX / toScreenPx(ornate, 1));
}

/** True when a drag of (dx, dy) canvas units is below the minimum shape size on screen. */
export function isTooSmallToKeep(
  ornate: Pick<CogniteOrnate, "stage">,
  dx: number,
  dy: number
): boolean {
  return toScreenPx(ornate, Math.max(Math.abs(dx), Math.abs(dy))) < MIN_DRAW_SCREEN_PX;
}

/**
 * The box spanned by a press point and the pointer: the press corner stays put and the opposite
 * corner follows the pointer in any direction. With `square`, the sides are equal (the longer
 * drag wins) and keep the drag direction - the same as a Shift-constrained resize. No side is
 * shorter than `minSide`.
 */
export function boxFromCorners(
  origin: { x: number; y: number },
  pointer: { x: number; y: number },
  square = false,
  minSide = 1
): { x: number; y: number; width: number; height: number } {
  const dx = pointer.x - origin.x;
  const dy = pointer.y - origin.y;
  let width = Math.max(minSide, Math.abs(dx));
  let height = Math.max(minSide, Math.abs(dy));
  if (square) {
    width = Math.max(width, height);
    height = width;
  }
  return {
    x: dx >= 0 ? origin.x : origin.x - width,
    y: dy >= 0 ? origin.y : origin.y - height,
    width,
    height,
  };
}

type TransformerHost = {
  transformer?: {
    nodes: () => unknown;
    setSelectedNodes: (nodes: never[]) => void;
  };
};

/** Select a shape that was just drawn so it can be moved, resized or restyled right away. */
export function selectDrawnNode(
  ornate: { transformer?: { setSelectedNodes: (nodes: never[]) => void } },
  node: Konva.Node
): void {
  ornate.transformer?.setSelectedNodes([node] as never[]);
}

/** Remove a just-drawn node that was discarded (no save, no undo step). */
export function discardDrawnNode(
  ornate: Pick<CogniteOrnate, "layers"> & TransformerHost,
  node: Konva.Node
): void {
  const transformer = ornate.transformer;
  if (transformer && (transformer.nodes() as Konva.Node[]).includes(node)) {
    transformer.setSelectedNodes([]);
  }
  node.destroy();
  ornate.layers?.main?.batchDraw?.();
}
