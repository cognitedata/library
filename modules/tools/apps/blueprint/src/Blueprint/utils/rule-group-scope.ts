import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { getBundleBulkApplyRuleGroupIds } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { flattenOrnateExport } from "@/ornate/ornate";

export type RuleGroupAssignmentScope = "this_shape" | "all_shapes";

type ScopeResolutionBlueprint = Pick<
  BlueprintDefinition,
  "ornateShapes" | "shapeRuleGroups" | "ruleBundles" | "ruleGroups"
>;

function shapeAttrsById(
  ornateShapes: BlueprintDefinition["ornateShapes"]
): Map<string, Record<string, unknown>> {
  const map = new Map<string, Record<string, unknown>>();
  for (const shape of flattenOrnateExport(ornateShapes)) {
    const shapeId =
      (shape as { attrs?: { id?: string }; id?: string }).attrs?.id ??
      (shape as { id?: string }).id;
    if (!shapeId) continue;
    const attrs = (shape as { attrs?: Record<string, unknown> }).attrs ?? {};
    map.set(String(shapeId), attrs);
  }
  return map;
}

function resourceIdsFromShapeAttrs(attrs: Record<string, unknown>): string[] {
  const out: string[] = [];
  const asset = String(attrs.coreAssetExternalId ?? "").trim();
  const ts = String(attrs.coreTimeseriesExternalId ?? "").trim();
  if (asset) out.push(asset);
  if (ts) out.push(ts);
  return out;
}

/**
 * Tags to show for a scoped rule group in list/sidebar UI.
 * Prefers persisted `group.tags`; falls back to resource external IDs on assigned shapes.
 */
export function resolveRuleGroupDisplayTags(
  blueprint: ScopeResolutionBlueprint | null | undefined,
  ruleGroup: Pick<RuleGroup, "id" | "tags"> | null | undefined
): string[] {
  const persisted = (ruleGroup?.tags ?? []).map((t) => String(t).trim()).filter(Boolean);
  if (persisted.length > 0) return persisted;

  if (!blueprint || !ruleGroup?.id) return [];

  const assignedShapeIds = Object.entries(blueprint.shapeRuleGroups ?? {})
    .filter(([, ids]) => (ids ?? []).includes(ruleGroup.id))
    .map(([shapeId]) => shapeId);

  if (assignedShapeIds.length === 0) return [];

  const attrsById = shapeAttrsById(blueprint.ornateShapes);
  const resourceIds = new Set<string>();
  for (const shapeId of assignedShapeIds) {
    const attrs = attrsById.get(shapeId) ?? {};
    for (const id of resourceIdsFromShapeAttrs(attrs)) {
      resourceIds.add(id);
    }
  }

  if (resourceIds.size === 0) return [];

  const derived = [...resourceIds];
  const scope = inferRuleGroupAssignmentScope(blueprint, ruleGroup.id);
  if (scope === "this_shape") return derived;
  if (derived.length === 1) return derived;

  return [];
}

function canvasShapeIds(blueprint: Pick<BlueprintDefinition, "ornateShapes">): string[] {
  const ids: string[] = [];
  for (const shape of flattenOrnateExport(blueprint.ornateShapes)) {
    const shapeId =
      (shape as { attrs?: { id?: string }; id?: string }).attrs?.id ??
      (shape as { id?: string }).id;
    if (shapeId) ids.push(shapeId);
  }
  return ids;
}

/**
 * Infer whether a rule group is scoped to a single shape or all shapes,
 * based on persisted `shapeRuleGroups` and bundle bulk-apply membership.
 */
export function inferRuleGroupAssignmentScope(
  blueprint: Pick<
    BlueprintDefinition,
    "ornateShapes" | "shapeRuleGroups" | "ruleBundles" | "ruleGroups"
  >,
  ruleGroupId: string
): RuleGroupAssignmentScope {
  if (getBundleBulkApplyRuleGroupIds(blueprint as BlueprintDefinition).includes(ruleGroupId)) {
    return "all_shapes";
  }

  // Tagged groups carry a resource externalId (asset or TS) — they are resource-scoped regardless
  // of how many shapes they're assigned to (one asset may link N annotation rects).
  const group = (blueprint.ruleGroups ?? []).find((g) => g.id === ruleGroupId);
  if ((group?.tags ?? []).length > 0) {
    return "this_shape";
  }

  const assignedShapeIds = Object.entries(blueprint.shapeRuleGroups ?? {})
    .filter(([, ids]) => (ids ?? []).includes(ruleGroupId))
    .map(([shapeId]) => shapeId);

  if (assignedShapeIds.length <= 1) {
    return assignedShapeIds.length === 1 ? "this_shape" : "all_shapes";
  }

  const allShapeIds = canvasShapeIds(blueprint);
  if (allShapeIds.length > 0 && assignedShapeIds.length >= allShapeIds.length) {
    return "all_shapes";
  }

  // Multiple shapes but not the full canvas — still treat as broad / all-shapes scope.
  return "all_shapes";
}
