import type Konva from "konva";

/**
 * `node.zIndex(i)` that never asks Konva for a slot past the last sibling. Konva logs
 * "Unexpected value N for zIndex" (and ignores the call) for an out-of-range index, which happens
 * whenever the intended slot is simply "on top".
 */
export function setZIndexClamped(node: Konva.Node, index: number): void {
  const siblings = node.getParent()?.children?.length ?? 0;
  if (siblings === 0) return;
  node.zIndex(Math.max(0, Math.min(index, siblings - 1)));
}
