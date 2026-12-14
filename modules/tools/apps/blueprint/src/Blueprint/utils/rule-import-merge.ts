import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { nextDisplayOrder } from "@/Blueprint/utils/list-order";

/**
 * An import only adds. It is merged into the blueprint as it is when the import returns (the user
 * may have edited, reordered or toggled rules while it ran), never into the copy taken before.
 */

/**
 * The groups `importedIds` adds to `latest`: those not on the blueprint yet, taken from what the
 * import returned, appended after the last one. Groups already on the blueprint stay as they are.
 */
export function mergeImportedRuleGroups(
  latest: readonly RuleGroup[],
  returned: readonly RuleGroup[],
  importedIds: readonly string[]
): RuleGroup[] {
  const have = new Set(latest.map((g) => g.id));
  const returnedById = new Map(returned.map((g) => [g.id, g]));
  let order = nextDisplayOrder(latest);
  const added: RuleGroup[] = [];
  for (const id of importedIds) {
    const group = returnedById.get(id);
    if (!group || have.has(id)) continue;
    have.add(id);
    added.push({ ...group, displayOrder: order++ });
  }
  return [...latest, ...added];
}

/** The imported bundle appended to `latest`; the bundles already there are left as they are. */
export function mergeImportedRuleBundle(
  latest: readonly RuleBundle[],
  imported: RuleBundle | undefined
): RuleBundle[] {
  if (!imported || latest.some((b) => b.id === imported.id)) return [...latest];
  return [...latest, { ...imported, displayOrder: nextDisplayOrder(latest) }];
}
