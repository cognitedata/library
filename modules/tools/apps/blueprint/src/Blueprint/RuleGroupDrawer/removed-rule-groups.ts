/**
 * Rule groups the user removed from a blueprint, until DMS agrees. A save that was already
 * running, a refetch that started before the delete and the page's union merge all still carry
 * the group; without a record of the delete any of them brings it back (and the next autosave
 * writes its edge again). The record is view state, never saved.
 */

import type { BlueprintDefinition } from "@/Blueprint/typings";
import { atomFamily } from "recoil";

export type RemovedRuleGroup = {
  id: string;
  /** A save without the group has been confirmed. */
  saved: boolean;
};

/** The removed groups of one blueprint (keyed by its externalId). */
export const removedRuleGroupIdsAtom = atomFamily<readonly RemovedRuleGroup[], string>({
  key: "removedRuleGroupIdsAtom",
  default: [],
});

export function removedRuleGroupIdSet(entries: readonly RemovedRuleGroup[]): ReadonlySet<string> {
  return new Set(entries.map((e) => e.id));
}

/** Notes a delete (not saved yet). A group removed again starts over. */
export function recordRemovedRuleGroups(
  entries: readonly RemovedRuleGroup[],
  ids: Iterable<string>
): readonly RemovedRuleGroup[] {
  const add = new Set(ids);
  if (add.size === 0) return entries;
  return [
    ...entries.filter((e) => !add.has(e.id)),
    ...[...add].map((id) => ({ id, saved: false })),
  ];
}

/** A save without these groups is confirmed. */
export function markRemovedRuleGroupsSaved(
  entries: readonly RemovedRuleGroup[],
  ids: Iterable<string>
): readonly RemovedRuleGroup[] {
  const saved = new Set(ids);
  if (!entries.some((e) => saved.has(e.id) && !e.saved)) return entries;
  return entries.map((e) => (saved.has(e.id) ? { ...e, saved: true } : e));
}

/** The delete failed, or the user brought the group back: it is no longer removed. */
export function forgetRemovedRuleGroups(
  entries: readonly RemovedRuleGroup[],
  ids: Iterable<string>
): readonly RemovedRuleGroup[] {
  const drop = new Set(ids);
  if (!entries.some((e) => drop.has(e.id))) return entries;
  return entries.filter((e) => !drop.has(e.id));
}

/**
 * A server snapshot arrived: a saved removal the server no longer lists is done for good. An
 * entry whose save is unconfirmed, or that the server still lists, stays.
 */
export function settleRemovedRuleGroups(
  entries: readonly RemovedRuleGroup[],
  serverGroupIds: ReadonlySet<string>
): readonly RemovedRuleGroup[] {
  if (!entries.some((e) => e.saved && !serverGroupIds.has(e.id))) return entries;
  return entries.filter((e) => !(e.saved && !serverGroupIds.has(e.id)));
}

/**
 * `definition` without the removed groups, their bundle memberships and their shape assignments.
 * The same object when nothing in it is removed.
 */
export function withoutRemovedRuleGroups<T extends BlueprintDefinition | undefined | null>(
  definition: T,
  removed: ReadonlySet<string>
): T {
  if (!definition || removed.size === 0) return definition;
  const hasGroup = (definition.ruleGroups ?? []).some((g) => removed.has(g.id));
  const hasMember = (definition.ruleBundles ?? []).some((b) =>
    (b.ruleGroupIds ?? []).some((id) => removed.has(id))
  );
  const hasAssignment = Object.values(definition.shapeRuleGroups ?? {}).some((ids) =>
    (ids ?? []).some((id) => removed.has(id))
  );
  if (!hasGroup && !hasMember && !hasAssignment) return definition;
  let shapeRuleGroups = definition.shapeRuleGroups;
  if (hasAssignment && shapeRuleGroups) {
    // Same result as RuleGroupsDrawer's pruneRuleGroupIdFromShapeRuleGroups, for every id at once.
    const kept: Record<string, string[]> = {};
    for (const [shapeKey, ids] of Object.entries(shapeRuleGroups)) {
      const filtered = (ids ?? []).filter((id) => !removed.has(id));
      if (filtered.length > 0) kept[shapeKey] = filtered;
    }
    shapeRuleGroups = kept;
  }
  return {
    ...definition,
    ruleGroups: hasGroup
      ? (definition.ruleGroups ?? []).filter((g) => !removed.has(g.id))
      : definition.ruleGroups,
    ruleBundles: hasMember
      ? (definition.ruleBundles ?? []).map((b) =>
          (b.ruleGroupIds ?? []).some((id) => removed.has(id))
            ? { ...b, ruleGroupIds: (b.ruleGroupIds ?? []).filter((id) => !removed.has(id)) }
            : b
        )
      : definition.ruleBundles,
    shapeRuleGroups,
  } as T;
}
