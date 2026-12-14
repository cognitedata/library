import type Konva from "konva";

/** Identifies a canvas selection: the same shapes give the same key, in any order. */
export function selectionKeyOf(nodes: readonly Konva.Node[]): string {
  return nodes
    .map((node) => String(node.id()))
    .sort()
    .join("|");
}
