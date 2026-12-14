import { compareIds } from "@/Blueprint/utils/list-order";

type OrderedItem = { id: string; displayOrder?: number };
type OrderedRule = { id: string; priority?: number };
type OrderedGroup = OrderedItem & { rules?: OrderedRule[] };
type OrderedBundle = OrderedItem & { ruleGroupIds?: string[] };

/** Stored order first (none last), then id: ties never depend on the order DMS lists edges in. */
export function byDisplayOrderThenId(a: OrderedItem, b: OrderedItem): number {
  const da = a.displayOrder ?? Number.POSITIVE_INFINITY;
  const db = b.displayOrder ?? Number.POSITIVE_INFINITY;
  if (da !== db) return da - db;
  return compareIds(a.id, b.id);
}

/** Stored priority first (none last), then id. */
function byPriorityThenId(a: OrderedRule, b: OrderedRule): number {
  const pa = a.priority ?? Number.POSITIVE_INFINITY;
  const pb = b.priority ?? Number.POSITIVE_INFINITY;
  if (pa !== pb) return pa - pb;
  return compareIds(a.id, b.id);
}

/** Rules by stored priority, then id; the priority becomes the position. */
export function sortAndRenumberRules<R extends OrderedRule>(rules: readonly R[]): R[] {
  return [...rules].sort(byPriorityThenId).map((rule, index) => ({ ...rule, priority: index }));
}

/**
 * Order is the position: what a save writes (`displayOrder` of groups and bundles, `priority` of
 * rules) and so what the next load reads back. Bundle members follow the group order (members not
 * in `ruleGroups` keep their place after them). Returns the same lists and objects where nothing
 * changes.
 */
export function numberRuleGraph<G extends OrderedGroup, B extends OrderedBundle>(
  ruleGroups: G[] | undefined,
  ruleBundles: B[] | undefined
): { ruleGroups: G[] | undefined; ruleBundles: B[] | undefined } {
  let groupsChanged = false;
  const groups = ruleGroups?.map((group, index) => {
    let rulesChanged = false;
    const rules = group.rules?.map((rule, position) => {
      if (rule.priority === position) return rule;
      rulesChanged = true;
      return { ...rule, priority: position };
    });
    if (group.displayOrder === index && !rulesChanged) return group;
    groupsChanged = true;
    return { ...group, displayOrder: index, ...(rulesChanged ? { rules } : {}) };
  });

  const position = new Map((ruleGroups ?? []).map((group, index) => [group.id, index]));
  const rank = (id: string) => position.get(id) ?? Number.POSITIVE_INFINITY;
  let bundlesChanged = false;
  const bundles = ruleBundles?.map((bundle, index) => {
    const members = bundle.ruleGroupIds;
    const sorted = members
      ? [...members].sort((a, b) => (rank(a) === rank(b) ? 0 : rank(a) < rank(b) ? -1 : 1))
      : undefined;
    const membersMoved = Boolean(members && sorted?.some((id, i) => id !== members[i]));
    if (bundle.displayOrder === index && !membersMoved) return bundle;
    bundlesChanged = true;
    return { ...bundle, displayOrder: index, ...(membersMoved ? { ruleGroupIds: sorted } : {}) };
  });

  return {
    ruleGroups: groupsChanged ? groups : ruleGroups,
    ruleBundles: bundlesChanged ? bundles : ruleBundles,
  };
}

/**
 * The rule graph as a load reads it: groups and bundles by stored order (ties by id), rules by
 * stored priority (ties by id), then numbered by position (`numberRuleGraph`).
 */
export function orderLoadedRuleGraph<G extends OrderedGroup, B extends OrderedBundle>(
  ruleGroups: readonly G[],
  ruleBundles: readonly B[]
): { ruleGroups: G[]; ruleBundles: B[] } {
  const ordered = numberRuleGraph(
    [...ruleGroups]
      .sort(byDisplayOrderThenId)
      .map((group) => ({ ...group, rules: sortAndRenumberRules(group.rules ?? []) })),
    [...ruleBundles]
      .sort(byDisplayOrderThenId)
      .map((bundle) => ({ ...bundle, ruleGroupIds: [...(bundle.ruleGroupIds ?? [])] }))
  );
  return { ruleGroups: ordered.ruleGroups ?? [], ruleBundles: ordered.ruleBundles ?? [] };
}
