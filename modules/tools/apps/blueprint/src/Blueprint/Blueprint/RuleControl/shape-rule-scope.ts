import type { RuleScopeEdit } from "@/Blueprint/RuleGroupDrawer/rule-scope-bridge";
import { LIBRARY_SCOPE_REASON } from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import {
  type ShapeLink,
  type ViewKinds,
  addToRuleGroupScope,
  bulkApplyGroupIds,
  removeFromRuleGroupScope,
  ruleGroupKinds,
  ruleGroupScope,
} from "@/Blueprint/utils/rule-targeting";

export const LAST_RESOURCE_REASON = "Only resource in scope";

const ALL_LABEL: Record<ShapeLink["kind"], string> = {
  asset: "Applies to all assets",
  timeseries: "Applies to all time series",
  file: "Applies to all files",
};

/** What the Inspector can do about one of the selected shape's groups. */
export type ShapeGroupScopeAction =
  /** The group applies to every shape of this kind: nothing to remove. */
  | { type: "all"; label: string }
  /** Removing is possible: this edit does it. */
  | { type: "remove"; edit: RuleScopeEdit }
  /** Removing isn't possible here, and why. */
  | { type: "blocked"; reason: string }
  /** The group reaches the shape some other way (e.g. a sheet's annotation box): no action. */
  | { type: "none" };

/** Library groups' scope is changed in the Rule Library only: a blueprint save never writes them. */
export function libraryScopeBlockedReason(group: Pick<RuleGroup, "isGlobal">): string | undefined {
  return group.isGlobal === true ? LIBRARY_SCOPE_REASON : undefined;
}

/**
 * How "Remove from this group" works for a group listed on the selected shape:
 * - a linked shape leaves the group's specific scope (its resource is taken out of the tags); a
 *   group scoped to all (or in a bulk-apply bundle) says so instead, and the last resource can't
 *   be taken out (no tags would mean all);
 * - an unlinked shape loses its explicit assignment.
 */
export function shapeGroupScopeAction(
  group: RuleGroup,
  link: ShapeLink | undefined,
  shapeKeys: ReadonlyArray<string>,
  options: { bundles?: RuleBundle[]; isSuperUser: boolean }
): ShapeGroupScopeAction {
  if (!link) {
    return { type: "remove", edit: { groupId: group.id, removeExplicit: [...shapeKeys] } };
  }
  const label = ALL_LABEL[link.kind];
  if (bulkApplyGroupIds({ ruleBundles: options.bundles ?? [] }).has(group.id)) {
    return { type: "all", label };
  }
  const scope = ruleGroupScope(group);
  if (scope === "all") return { type: "all", label };
  if (!scope.has(link.externalId)) return { type: "none" };
  const blocked = libraryScopeBlockedReason(group);
  if (blocked) return { type: "blocked", reason: blocked };
  const narrowed = removeFromRuleGroupScope(group, link.externalId);
  if (!narrowed) return { type: "blocked", reason: LAST_RESOURCE_REASON };
  return { type: "remove", edit: { groupId: group.id, tags: narrowed.tags ?? [] } };
}

/** A group "Apply a rule group…" offers, with the edit that applies it (or why it can't). */
export type ApplicableGroup = {
  group: RuleGroup;
  edit?: RuleScopeEdit;
  blockedReason?: string;
};

/**
 * The groups "Apply a rule group…" offers for the selected shape, in list order:
 * - a linked shape: groups with rules for its kind whose specific scope doesn't include its
 *   resource yet; applying adds the resource to the scope;
 * - an unlinked shape: groups it doesn't hold yet; applying assigns it explicitly.
 * Groups that already apply (scope all, bulk-apply, or listed in `currentIds`) are left out.
 */
export function applicableGroupsForShape(
  groups: ReadonlyArray<RuleGroup>,
  link: ShapeLink | undefined,
  shapeKey: string,
  currentIds: ReadonlyArray<string>,
  options: { bundles?: RuleBundle[]; kinds: ViewKinds; isSuperUser: boolean }
): ApplicableGroup[] {
  const current = new Set(currentIds);
  const bulk = bulkApplyGroupIds({ ruleBundles: options.bundles ?? [] });
  const out: ApplicableGroup[] = [];
  for (const group of groups) {
    if (current.has(group.id)) continue;
    if (!link) {
      out.push({ group, edit: { groupId: group.id, addExplicit: [shapeKey] } });
      continue;
    }
    if (bulk.has(group.id)) continue;
    if (!ruleGroupKinds(group, options.kinds).has(link.kind)) continue;
    const scope = ruleGroupScope(group);
    if (scope === "all" || scope.has(link.externalId)) continue;
    const blocked = libraryScopeBlockedReason(group);
    if (blocked) {
      out.push({ group, blockedReason: blocked });
      continue;
    }
    const tags = addToRuleGroupScope(group, [link.externalId]).tags ?? [];
    out.push({ group, edit: { groupId: group.id, tags } });
  }
  return out;
}
