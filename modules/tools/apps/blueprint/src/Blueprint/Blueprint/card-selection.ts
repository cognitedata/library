/** The one node a popup card may open for: cards never open for a multi-selection or no selection. */
export function cardTargetNode<T>(nodes: readonly T[] | null | undefined): T | undefined {
  return nodes?.length === 1 ? nodes[0] : undefined;
}
