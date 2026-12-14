/**
 * Type guards and assertions for CDF Data Modeling instance payloads.
 * Centralizes `unknown` → `CDFNode` boundaries instead of scattered `as unknown as` casts.
 */

/** Raw node from CDF instances.list / retrieve APIs */
export interface CDFNode {
  externalId: string;
  space: string;
  instanceType: "node" | "edge";
  version?: number;
  properties?: Record<string, Record<string, Record<string, unknown>>>;
  [key: string]: unknown;
}

/** The fields property readers use; SDK node and edge results satisfy it without a cast. */
export type CDFInstanceLike = Pick<CDFNode, "externalId" | "space" | "properties">;

export function isCDFNode(item: unknown): item is CDFNode {
  if (item == null || typeof item !== "object") return false;
  const o = item as Record<string, unknown>;
  return (
    typeof o.externalId === "string" &&
    typeof o.space === "string" &&
    (o.instanceType === "node" || o.instanceType === "edge")
  );
}

export function assertCDFNode(item: unknown): CDFNode {
  if (!isCDFNode(item)) {
    throw new Error("Expected a CDF DMS node (externalId, space, instanceType)");
  }
  return item;
}

export function assertCDFNodes(items: unknown[]): CDFNode[] {
  return items.map((item, i) => {
    if (!isCDFNode(item)) {
      throw new Error(`Expected CDF DMS node at index ${i}`);
    }
    return item;
  });
}

/** Safe optional: returns undefined if missing or not a node shape */
export function optionalCDFNodeAt(
  items: unknown[] | undefined,
  index: number
): CDFNode | undefined {
  const raw = items?.[index];
  return raw != null && isCDFNode(raw) ? raw : undefined;
}

export type EdgeWithEndNode = CDFNode & {
  endNode: { space: string; externalId: string };
};

export function isEdgeWithEndNode(edge: unknown): edge is EdgeWithEndNode {
  if (!isCDFNode(edge)) return false;
  const end = (edge as Record<string, unknown>).endNode;
  if (end == null || typeof end !== "object") return false;
  const e = end as Record<string, unknown>;
  return typeof e.space === "string" && typeof e.externalId === "string";
}

/**
 * Annotation / graph-query edge: optional endNode (may be absent while filtering).
 */
export interface AnnotationEdge {
  externalId: string;
  space: string;
  type?: { space?: string; externalId?: string };
  endNode?: { space: string; externalId: string };
  properties?: Record<string, Record<string, unknown>>;
}

export function isAnnotationEdge(item: unknown): item is AnnotationEdge {
  if (item == null || typeof item !== "object") return false;
  const o = item as Record<string, unknown>;
  return typeof o.externalId === "string" && typeof o.space === "string";
}
