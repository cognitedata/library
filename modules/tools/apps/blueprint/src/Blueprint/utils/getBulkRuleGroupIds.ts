import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import {
  isAssetAnnotationTarget,
  isAssetLinkedDrawing,
} from "@/Blueprint/utils/annotation-targets";
import { normalizeRuleBundle } from "@/Blueprint/utils/normalize-rule-bundle";
import { flattenOrnateExport } from "@/ornate/ornate";

/**
 * Walk the Konva export tree and return IDs of diagram annotation rects whose rule-group
 * edges can be inherited at runtime from their FILE_URL parent (so we skip persisting
 * redundant edges for them). TS-linked and asset-linked annotation rects are NOT included —
 * their edges carry resource-specific group assignments that cannot be inferred from inheritance.
 *
 * Exported so regression tests import the real guard logic instead of re-implementing it.
 * The critical invariant: shapes with `coreTimeseriesExternalId` or `coreAssetExternalId`
 * must NOT be skipped — their explicit assignments must survive save/reload.
 */
export function collectDiagramAnnotationRectIdsForSkip(
  nodes: Array<{ id?: string; attrs?: Record<string, unknown>; children?: unknown[] }> | undefined
): Set<string> {
  const result = new Set<string>();
  const visit = (
    ns: Array<{ id?: string; attrs?: Record<string, unknown>; children?: unknown[] }> | undefined
  ): void => {
    for (const n of ns || []) {
      const attrs = n.attrs;
      const oid = attrs?.id ?? n.id;
      const parentFileId = attrs?.parentFileId;
      if (
        typeof oid === "string" &&
        oid.length > 0 &&
        parentFileId != null &&
        String(parentFileId).length > 0 &&
        !attrs?.parentAssetShapeId &&
        // Resource-linked annotation rects have explicit group assignments that cannot be
        // inferred from inheritance — their edges MUST be persisted.
        !attrs?.coreTimeseriesExternalId &&
        !attrs?.coreAssetExternalId
      ) {
        result.add(oid);
      }
      const ch = n.children;
      if (Array.isArray(ch) && ch.length > 0) {
        visit(ch as Array<{ id?: string; attrs?: Record<string, unknown>; children?: unknown[] }>);
      }
    }
  };
  visit(nodes);
  return result;
}

function fileUrlShapeId(shape: unknown): string | null {
  const attrs = (shape as { attrs?: Record<string, unknown> }).attrs ?? {};
  if (attrs.type !== "FILE_URL") return null;
  const id = String(attrs.id ?? (shape as { id?: string }).id ?? "");
  return id || null;
}

/**
 * Rule group IDs that are currently assigned to any FILE_URL parent on the canvas,
 * restricted to groups that still exist in the blueprint.
 * Used to auto-apply the same rules when a new file is added or annotations inherit from a parent.
 */
export function getBulkRuleGroupIds(blueprint: BlueprintDefinition): string[] {
  const flat = flattenOrnateExport(blueprint.ornateShapes);
  const seen = new Set<string>();
  const ordered: string[] = [];

  for (const shape of flat) {
    const shapeId = fileUrlShapeId(shape);
    if (!shapeId) continue;
    const assigned = blueprint.shapeRuleGroups?.[shapeId];
    if (!assigned?.length) continue;
    for (const gid of assigned) {
      if (seen.has(gid)) continue;
      seen.add(gid);
      ordered.push(gid);
    }
  }

  const byId = new Map((blueprint.ruleGroups ?? []).map((g) => [g.id, g]));
  return ordered.filter((gid) => byId.has(gid));
}

/**
 * Enabled rule group IDs from bundles that have `bulkApply: true` (library / cascade bundles).
 * Used when exploding pages or inheriting to annotations so "apply everywhere" bundles
 * propagate even when no FILE_URL row had shapeRuleGroups yet.
 */
/**
 * Rule groups to evaluate for a shape. TS-linked shapes use explicit assignments only
 * (tag-matched per series at import); bulk-apply bundles must not bleed onto every TS tag.
 */
export function resolveAssignedRuleGroupIdsForEval(
  explicitIds: string[],
  bulkApplyGroupIds: string[],
  options: { isTimeseriesShape: boolean }
): string[] {
  if (options.isTimeseriesShape) {
    return [...explicitIds];
  }
  return [...new Set([...explicitIds, ...bulkApplyGroupIds])];
}

export function getBundleBulkApplyRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">,
  options?: { ignoreGroupEnabled?: boolean; ignoreBundleEnabled?: boolean }
): string[] {
  const byId = new Map((blueprint.ruleGroups ?? []).map((g) => [g.id, g]));
  const seen = new Set<string>();
  const ordered: string[] = [];

  for (const raw of blueprint.ruleBundles ?? []) {
    const bundle = normalizeRuleBundle(raw);
    if (!bundle.bulkApply) continue;
    if (!options?.ignoreBundleEnabled && !bundle.enabled) continue;
    for (const gid of bundle.ruleGroupIds ?? []) {
      if (seen.has(gid)) continue;
      const g = byId.get(gid);
      if (!g) continue;
      if (!options?.ignoreGroupEnabled && g.enabled === false) continue;
      seen.add(gid);
      ordered.push(gid);
    }
  }
  return ordered;
}

/**
 * After loading `shapeRuleGroups` from DMS, fill missing entries for asset annotations (diagram
 * annotation rects and linked drawings) from their sheet's groups.
 * Avoids an expensive endNode edge supplement when per-rect `shape.hasRuleGroup` edges are not persisted (D7).
 */
export function inheritDiagramAnnotationShapeRuleGroups(
  blueprint: Pick<
    BlueprintDefinition,
    "ornateShapes" | "shapeRuleGroups" | "ruleGroups" | "ruleBundles"
  >
): Record<string, string[]> {
  const base: Record<string, string[]> = { ...(blueprint.shapeRuleGroups ?? {}) };

  for (const raw of flattenOrnateExport(blueprint.ornateShapes ?? [])) {
    const attrs = (raw as { attrs?: Record<string, unknown> }).attrs ?? {};
    const sid = String(attrs.id ?? (raw as { id?: string }).id ?? "");
    if (!sid) continue;
    if (base[sid]?.length) continue;
    // TS-linked shapes are not annotations: their rule groups are TS-specific and must be loaded
    // from their persisted shape.hasRuleGroup edges instead.
    const inherited = inheritedAssetAnnotationRuleGroupIds(blueprint, attrs);
    if (inherited.length > 0) {
      base[sid] = [...inherited];
    }
  }
  return base;
}

/**
 * Rule groups that apply to non-TS annotation rects via inheritance.
 * Resolves directly from the blueprint's rule groups and bundles — no FILE_URL
 * proxy lookup needed. Annotation rects get:
 *   1. All no-tag (generic) rule groups — asset / annotation / relation rules
 *   2. All groups from bulkApply bundles (ignoring enabled state — D1 disables
 *      all groups on load; downstream consumers handle enabled filtering)
 * Tagged (TS-specific) groups are excluded — those are persisted per-shape.
 *
 * The `primaryFileShapeId` / `alternateFileShapeId` params are retained for API
 * compatibility but are no longer used for resolution.
 */
export function resolveAnnotationInheritanceRuleIds(
  blueprint: BlueprintDefinition,
  _primaryFileShapeId: string,
  _alternateFileShapeId?: string
): string[] {
  return sheetRuleGroupIds(blueprint);
}

function sheetRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">
): string[] {
  const seen = new Set<string>();
  const merged: string[] = [];

  for (const g of blueprint.ruleGroups ?? []) {
    if ((g.tags ?? []).length > 0) continue;
    if (seen.has(g.id)) continue;
    seen.add(g.id);
    merged.push(g.id);
  }

  for (const gid of getBundleBulkApplyRuleGroupIds(blueprint, {
    ignoreGroupEnabled: true,
    ignoreBundleEnabled: true,
  })) {
    if (seen.has(gid)) continue;
    seen.add(gid);
    merged.push(gid);
  }

  return merged;
}

/** Rule group IDs tagged with a specific asset externalId (shape-scoped asset rules). */
export function resolveAssetTaggedRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups">,
  assetExternalId: string
): string[] {
  const ext = assetExternalId.trim();
  if (!ext) return [];
  return (blueprint.ruleGroups ?? []).filter((g) => (g.tags ?? []).includes(ext)).map((g) => g.id);
}

/**
 * Rule groups of an asset annotation (diagram annotation rect or linked drawing): its sheet's
 * groups (no-tag + bulkApply, the same on every sheet) plus the groups tagged with its asset.
 */
export function resolveAssetAnnotationRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">,
  assetExternalId: unknown
): string[] {
  const ruleIds = sheetRuleGroupIds(blueprint);
  const assetExt = String(assetExternalId ?? "").trim();
  if (assetExt) {
    for (const gid of resolveAssetTaggedRuleGroupIds(blueprint, assetExt)) {
      if (!ruleIds.includes(gid)) ruleIds.push(gid);
    }
  }
  return ruleIds;
}

/**
 * The asset whose tagged groups an annotation without an entry inherits: diagram rects inherit
 * their sheet's groups only (as they always have), linked drawings also their asset's groups.
 */
function annotationAssetForInheritance(attrs: Record<string, unknown>): unknown {
  return isAssetLinkedDrawing(attrs) ? attrs.coreAssetExternalId : undefined;
}

/** Rule groups an asset annotation without a `shapeRuleGroups` entry inherits ([] for other shapes). */
export function inheritedAssetAnnotationRuleGroupIds(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">,
  attrs: Record<string, unknown>
): string[] {
  if (!isAssetAnnotationTarget(attrs)) return [];
  return resolveAssetAnnotationRuleGroupIds(blueprint, annotationAssetForInheritance(attrs));
}

/**
 * Rule groups to seed onto a newly-created annotation rect at explode/load time:
 * generic inheritance (no-tag + bulkApply) plus asset-tagged groups matching the shape.
 */
export function resolveAnnotationShapeRuleGroupsOnAdd(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">,
  _fileId: string,
  shapeAttrs: { coreAssetExternalId?: unknown }
): string[] {
  return resolveAssetAnnotationRuleGroupIds(blueprint, shapeAttrs.coreAssetExternalId);
}

/** Add `ruleGroupIds` to a shape's entry; returns `shapeRuleGroups` itself when nothing changed. */
export function addShapeRuleGroupIds(
  shapeRuleGroups: Record<string, string[]>,
  shapeKey: string,
  ruleGroupIds: readonly string[]
): Record<string, string[]> {
  const existing = shapeRuleGroups[shapeKey] ?? [];
  const missing = ruleGroupIds.filter((id) => !existing.includes(id));
  if (missing.length === 0) return shapeRuleGroups;
  return { ...shapeRuleGroups, [shapeKey]: [...existing, ...missing] };
}

/**
 * When a rule group is scoped to a resource-linked shape, persist the resource externalId
 * as a tag so inheritance resolution can exclude it (mirrors TS tag pattern).
 */
export function tagRuleGroupForResourceScope(
  group: RuleGroup,
  assignToResourceId?: { type: "asset" | "timeseries" | "file"; externalId: string }
): RuleGroup {
  if (!assignToResourceId) return group;
  const { type, externalId } = assignToResourceId;
  if ((type !== "asset" && type !== "timeseries") || !externalId.trim()) return group;
  const tags = [...(group.tags ?? [])];
  if (!tags.includes(externalId)) tags.push(externalId);
  const tagged = { ...group, tags };
  return tagged;
}

/**
 * Rule group IDs to assign to each page after "explode to pages".
 * Includes groups on the FILE_URL parent and on any canvas shape that lists this file
 * as `parentFileId` (e.g. diagram annotation rects). That covers the case where bulk /
 * "apply to all" hit annotations but missed the parent because `ornateShapes` lagged in Recoil.
 */
export function collectRuleGroupIdsForExplodeMigration(
  blueprint: BlueprintDefinition,
  oldShapeId: string
): string[] {
  const seen = new Set<string>();
  const ordered: string[] = [];
  const push = (ids: string[] | undefined) => {
    for (const gid of ids || []) {
      if (seen.has(gid)) continue;
      seen.add(gid);
      ordered.push(gid);
    }
  };

  push(blueprint.shapeRuleGroups?.[oldShapeId]);

  for (const raw of flattenOrnateExport(blueprint.ornateShapes)) {
    const attrs = (raw as { attrs?: Record<string, unknown> }).attrs ?? {};
    const sid = String(attrs.id ?? (raw as { id?: string }).id ?? "");
    if (!sid) continue;
    if (attrs.parentFileId !== oldShapeId) continue;
    push(blueprint.shapeRuleGroups?.[sid]);
  }

  return ordered;
}
