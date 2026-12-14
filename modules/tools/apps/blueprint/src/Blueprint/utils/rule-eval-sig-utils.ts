import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  getBulkRuleGroupIds,
  getBundleBulkApplyRuleGroupIds,
} from "@/Blueprint/utils/getBulkRuleGroupIds";

/** Parse group enabled flags from a ruleEnabledSig string (format: "id:1:rules...|id:0:rules...|~..."). */
export function parseGroupsFromSig(sig: string): Map<string, boolean> {
  const [groupsPart = ""] = sig.split("~");
  const result = new Map<string, boolean>();
  for (const entry of groupsPart.split("|").filter(Boolean)) {
    const first = entry.indexOf(":");
    const second = entry.indexOf(":", first + 1);
    if (first === -1) continue;
    const id = entry.slice(0, first);
    const enabledStr = second === -1 ? entry.slice(first + 1) : entry.slice(first + 1, second);
    result.set(id, enabledStr === "1");
  }
  return result;
}

/** Parse bundle enabled flags from a ruleEnabledSig string (format: "...~bid:1|bid:0"). */
export function parseBundlesFromSig(sig: string): Map<string, boolean> {
  const parts = sig.split("~");
  const bundlesPart = parts[1] ?? "";
  const result = new Map<string, boolean>();
  for (const entry of bundlesPart.split("|").filter(Boolean)) {
    const colon = entry.indexOf(":");
    if (colon === -1) continue;
    result.set(entry.slice(0, colon), entry.slice(colon + 1) === "1");
  }
  return result;
}

/**
 * Compute the set of rule group IDs whose effective enabled/suppressed state changed between
 * two ruleEnabledSig snapshots. Used to skip shapes that cannot be affected by the toggle.
 * Returns null if a bulk-apply group changed (all shapes must be re-evaluated in that case).
 */
export function computeAffectedGroupIds(
  prevSig: string,
  newSig: string,
  bp: BlueprintDefinition | undefined
): Set<string> | null {
  const changedGroupIds = new Set<string>();

  const prevGroups = parseGroupsFromSig(prevSig);
  const newGroups = parseGroupsFromSig(newSig);
  for (const id of prevGroups.keys()) {
    if (!newGroups.has(id)) return null;
  }
  for (const [id, enabled] of newGroups) {
    if (prevGroups.get(id) !== enabled) changedGroupIds.add(id);
  }

  const prevBundles = parseBundlesFromSig(prevSig);
  const newBundles = parseBundlesFromSig(newSig);
  for (const id of prevBundles.keys()) {
    if (!newBundles.has(id)) return null;
  }
  for (const [id, enabled] of newBundles) {
    if (prevBundles.get(id) !== enabled) {
      const bundle = bp?.ruleBundles?.find((b) => b.id === id);
      for (const gId of bundle?.ruleGroupIds ?? []) changedGroupIds.add(gId);
    }
  }

  // If any changed group is a bulk-apply group, all shapes are affected — return null to signal "no filter"
  const bulkApplyIds = new Set(getBundleBulkApplyRuleGroupIds(bp ?? ({} as BlueprintDefinition)));
  for (const id of changedGroupIds) {
    if (bulkApplyIds.has(id)) return null;
  }

  // FILE_URL-assigned groups affect all diagram annotation rects via inheritance — full eval required.
  const fileUrlGroupIds = new Set(getBulkRuleGroupIds(bp ?? ({} as BlueprintDefinition)));
  for (const id of changedGroupIds) {
    if (fileUrlGroupIds.has(id)) return null;
  }

  // Generic (no-tag) rule groups apply to all non-TS shapes including annotation rects.
  for (const id of changedGroupIds) {
    const group = bp?.ruleGroups?.find((g) => g.id === id);
    if (group && !group.tags?.length) return null;
  }

  return changedGroupIds;
}
