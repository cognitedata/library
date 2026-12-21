import type { OrnateShapeObject } from "@/ornate/ornate";

/** Konva attrs.name for relation rule badge container groups (`rbadge_*`). */
export const RELATION_BADGE_GROUP_NAME = "relation-badge-group";

export const RELATION_BADGE_ID_PREFIX = "rbadge_";

export const TS_RULE_TINT_ID_PREFIX = "ts-rule-tint-";

function ornateShapeIdFromExportNode(shape: OrnateShapeObject): string {
  return String(shape.attrs?.id ?? "");
}

/** True for runtime-only Konva nodes that must never be persisted to DMS. */
export function isEphemeralOrnateExportShape(shape: OrnateShapeObject): boolean {
  const id = ornateShapeIdFromExportNode(shape);
  if (id.startsWith(RELATION_BADGE_ID_PREFIX)) return true;
  if (id.startsWith(TS_RULE_TINT_ID_PREFIX)) return true;
  const name = shape.attrs?.name;
  if (name === RELATION_BADGE_GROUP_NAME || name === "ts-rule-tint") return true;
  if (shape.attrs?.preventSerialize === true) return true;
  return false;
}

/** Remove ephemeral overlay nodes from an ornate export tree (depth-first). */
export function stripEphemeralOrnateExportNodes(
  nodes: OrnateShapeObject[] | undefined
): OrnateShapeObject[] {
  const out: OrnateShapeObject[] = [];
  for (const node of nodes ?? []) {
    if (isEphemeralOrnateExportShape(node)) continue;
    const children = stripEphemeralOrnateExportNodes(node.children);
    out.push({ ...node, children });
  }
  return out;
}
