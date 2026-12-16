import type { OrnateShapeObject } from "@/ornate/ornate";
import type { CanvasShapeInstance } from "@/utils/cdf/blueprint-types";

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

export function isEphemeralCanvasShapeInstance(shape: CanvasShapeInstance): boolean {
  const cfg = shape.shapeConfig as
    | { id?: string; attrs?: { id?: string; name?: string } }
    | undefined;
  const ornateId = String(cfg?.attrs?.id ?? cfg?.id ?? shape.externalId ?? "");
  if (ornateId.startsWith(RELATION_BADGE_ID_PREFIX)) return true;
  if (ornateId.startsWith(TS_RULE_TINT_ID_PREFIX)) return true;
  if (shape.attrsName === RELATION_BADGE_GROUP_NAME) return true;
  if (cfg?.attrs?.name === RELATION_BADGE_GROUP_NAME) return true;
  if (cfg?.attrs?.name === "ts-rule-tint") return true;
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

/**
 * Drop persisted relation-badge / ts-tint CanvasShape rows and any rows parented under them.
 * Repairs historical saves that leaked overlay nodes into DMS.
 */
export function stripEphemeralCanvasShapeInstances(
  shapes: CanvasShapeInstance[]
): CanvasShapeInstance[] {
  const ephemeralExternalIds = new Set(
    shapes.filter(isEphemeralCanvasShapeInstance).map((s) => s.externalId)
  );
  if (ephemeralExternalIds.size === 0) return shapes;

  return shapes.filter((shape) => {
    if (isEphemeralCanvasShapeInstance(shape)) return false;
    const parentId = shape.parentShapeId;
    if (parentId && ephemeralExternalIds.has(parentId)) return false;
    return true;
  });
}
