import type { OrnateExport } from "@/ornate";
import { flattenOrnateExport } from "@/ornate/ornate";

export type RuleGroupAssignTarget = "all_asset_shapes" | "all_timeseries_shapes" | "all";
export type RuleGroupResourceType = "asset" | "timeseries" | "file";

/** Assign a rule group to shapes matching the target (mirrors BlueprintAgentActions.assignRuleGroup). */
export function assignRuleGroupByTarget(
  shapeRuleGroups: Record<string, string[]>,
  ornateShapes: OrnateExport | undefined,
  ruleGroupId: string,
  target: RuleGroupAssignTarget
): Record<string, string[]> {
  const nextMap: Record<string, string[]> = { ...shapeRuleGroups };
  const flat = flattenOrnateExport(ornateShapes);
  for (const n of flat) {
    const attrs = (n as { attrs?: Record<string, unknown> }).attrs ?? {};
    const sid = typeof attrs.id === "string" && attrs.id.length > 0 ? attrs.id : undefined;
    if (!sid) continue;
    const hasA = Boolean(attrs.coreAssetExternalId);
    const hasTs = Boolean(attrs.coreTimeseriesExternalId);
    let match = false;
    if (target === "all") match = true;
    else if (target === "all_asset_shapes" && hasA) match = true;
    else if (target === "all_timeseries_shapes" && hasTs) match = true;
    if (!match) continue;
    const cur = nextMap[sid] ? [...nextMap[sid]] : [];
    if (!cur.includes(ruleGroupId)) cur.push(ruleGroupId);
    nextMap[sid] = cur;
  }
  return nextMap;
}
