import { isComplementaryTsThresholdPair } from "@/Blueprint/utils/rule-thresholds";

/**
 * Pure helpers for rule/group toggle checked state and individual rule toggle mutations.
 * Exported so regression tests import the real logic instead of re-implementing it.
 * Re-implementing in tests defeats the lock — a change to the formula passes the copy but breaks prod.
 */

/** Returns true when the rule switch should appear checked. */
export function computeRuleCheckedState(
  ruleEnabled: boolean | undefined,
  groupEnabled: boolean | undefined,
  parentDisabled: boolean
): boolean {
  const effectiveGroupOff = groupEnabled === false || parentDisabled;
  return ruleEnabled !== false && !effectiveGroupOff;
}

/** Returns true when a group-inside-bundle switch should appear checked. */
export function computeGroupCheckedState(
  groupEnabled: boolean | undefined,
  bundleEnabled: boolean | undefined
): boolean {
  return groupEnabled !== false && bundleEnabled !== false;
}

/** Rule switch `checked`: the rule's own flag and its parents' (a toggle updates Recoil at once, nothing is pending). */
export function computeRuleSwitchChecked(opts: {
  ruleEnabled?: boolean;
  groupEnabled?: boolean;
  bundleEnabled?: boolean;
}): boolean {
  return computeRuleCheckedState(opts.ruleEnabled, opts.groupEnabled, opts.bundleEnabled === false);
}

export type ToggleRuleRow = {
  id: string;
  enabled?: boolean;
  type?: string;
  expression?: string;
  output?: { fill?: string };
};
export type ToggleRuleGroup = { id: string; enabled?: boolean; rules?: ToggleRuleRow[] };
export type ToggleRuleBundle = { id: string; enabled?: boolean; ruleGroupIds?: string[] };

/**
 * The one "is this group off" predicate: a group is off when its own switch is off, or when it
 * sits in bundles and every one of them is off. Evaluation skips such a group, so no result will
 * ever arrive for it.
 */
export function isRuleGroupEffectivelyOff(
  group: Pick<ToggleRuleGroup, "id" | "enabled">,
  bundles: ReadonlyArray<Pick<ToggleRuleBundle, "enabled" | "ruleGroupIds">> | undefined
): boolean {
  if (group.enabled === false) return true;
  const containing = (bundles ?? []).filter((b) => (b.ruleGroupIds ?? []).includes(group.id));
  return containing.length > 0 && containing.every((b) => b.enabled === false);
}

/**
 * Reconciles the toggle hierarchy between rule groups and rule bundles:
 * - A group that has at least one rule and whose rules are all `enabled === false` becomes `enabled: false`.
 * - A bundle with at least one member group (`ruleGroupIds` resolving to existing groups) is `enabled`
 *   exactly when at least one member group is enabled (`enabled !== false`). A bundle with no resolvable
 *   members keeps its own flag.
 * - Each bundle is derived independently.
 * Returns the exact same array references when nothing changed.
 */
export function reconcileToggleHierarchy<
  G extends ToggleRuleGroup = ToggleRuleGroup,
  B extends ToggleRuleBundle = ToggleRuleBundle,
>(ruleGroups: G[], ruleBundles: B[]): { ruleGroups: G[]; ruleBundles: B[] } {
  let groupsChanged = false;
  const nextGroups = ruleGroups.map((group) => {
    const rules = group.rules ?? [];
    if (rules.length > 0 && rules.every((r) => r.enabled === false)) {
      if (group.enabled !== false) {
        groupsChanged = true;
        return { ...group, enabled: false };
      }
    }
    return group;
  });

  const groupMap = new Map<string, G>();
  for (const g of nextGroups) {
    groupMap.set(g.id, g);
  }

  let bundlesChanged = false;
  const nextBundles = ruleBundles.map((bundle) => {
    const memberIds = bundle.ruleGroupIds ?? [];
    const resolvableMembers: G[] = [];
    for (const gid of memberIds) {
      const g = groupMap.get(gid);
      if (g) {
        resolvableMembers.push(g);
      }
    }
    if (resolvableMembers.length > 0) {
      const shouldBeEnabled = resolvableMembers.some((g) => g.enabled !== false);
      if ((bundle.enabled !== false) !== shouldBeEnabled) {
        bundlesChanged = true;
        return { ...bundle, enabled: shouldBeEnabled };
      }
    }
    return bundle;
  });

  return {
    ruleGroups: groupsChanged ? nextGroups : ruleGroups,
    ruleBundles: bundlesChanged ? nextBundles : ruleBundles,
  };
}

export type ApplyIndividualRuleToggleParams = {
  ruleGroups: ToggleRuleGroup[];
  ruleBundles: ToggleRuleBundle[];
  groupId: string;
  ruleId: string;
  on: boolean;
  groupEnabled: boolean | undefined;
  containingBundle?: { id: string; enabled?: boolean };
};

export type ApplyIndividualRuleToggleResult = {
  ruleGroups: ToggleRuleGroup[];
  ruleBundles: ToggleRuleBundle[];
};

/**
 * Mutates rule/group/bundle enabled flags for an individual rule switch toggle.
 * Enabling while group or bundle is off: turns group on, auto-enables bundle, isolates to this rule only.
 */
export function applyIndividualRuleToggle(
  params: ApplyIndividualRuleToggleParams
): ApplyIndividualRuleToggleResult {
  const { ruleGroups, ruleBundles, groupId, ruleId, on, groupEnabled, containingBundle } = params;
  const groupWasDisabled = groupEnabled === false;
  const bundleWasDisabled = containingBundle?.enabled === false;
  const parentWasOff = groupWasDisabled || bundleWasDisabled;
  const targetGroup = ruleGroups.find((g) => g.id === groupId);
  const enableFullThresholdPair =
    on && parentWasOff && targetGroup != null && isComplementaryTsThresholdPair(targetGroup);

  const nextGroups = ruleGroups.map((g) =>
    g.id !== groupId
      ? g
      : {
          ...g,
          enabled: on ? true : g.enabled,
          rules: (g.rules ?? []).map((r) => {
            if (r.id === ruleId) return { ...r, enabled: on };
            if (on && parentWasOff) {
              return { ...r, enabled: !!enableFullThresholdPair };
            }
            return r;
          }),
        }
  );

  let nextBundles = ruleBundles;
  if (on && containingBundle && containingBundle.enabled === false) {
    nextBundles = ruleBundles.map((b) =>
      b.id === containingBundle.id ? { ...b, enabled: true } : b
    );
  }

  return { ruleGroups: nextGroups, ruleBundles: nextBundles };
}

/**
 * Blueprint copy of a library rule group as it starts out after an import: the group and every
 * rule are explicitly `enabled: false` (an absent flag would be read as "on" by some paths),
 * whatever state the library entry has. The library entry itself is never touched.
 */
export function disableImportedRuleGroup<
  R extends { enabled?: boolean },
  G extends { enabled?: boolean; rules?: R[] },
>(group: G): G {
  return {
    ...group,
    enabled: false,
    rules: (group.rules ?? []).map((r) => ({ ...r, enabled: false })),
  };
}

/** The rule group ids `after` assigns to a shape that `before` does not, per shape key. */
export function addedRuleGroupAssignments(
  before: Record<string, string[]> | undefined,
  after: Record<string, string[]> | undefined
): Record<string, string[]> {
  const added: Record<string, string[]> = {};
  if (after === before) return added;
  for (const [shapeKey, ids] of Object.entries(after ?? {})) {
    const had = new Set(before?.[shapeKey] ?? []);
    const fresh = ids.filter((id) => !had.has(id));
    if (fresh.length > 0) added[shapeKey] = fresh;
  }
  return added;
}

type ToggleFlagged = { id: string; enabled?: boolean; rules?: ToggleRuleRow[] };

/**
 * `items` with the on/off flags of the same ids in `source` (for a group, also those of its rules).
 * Ids `source` does not know keep their flags; the array itself is returned when nothing differs.
 */
export function withToggleFlagsFrom<T extends ToggleFlagged>(
  items: T[] | undefined,
  source: ReadonlyArray<ToggleFlagged> | undefined
): T[] | undefined {
  if (!items || !source) return items;
  const byId = new Map(source.map((s) => [s.id, s]));
  let changed = false;
  const next = items.map((item) => {
    const from = byId.get(item.id);
    if (!from) return item;
    let rules = item.rules;
    if (item.rules && from.rules) {
      const fromRules = new Map(from.rules.map((r) => [r.id, r]));
      const mapped = item.rules.map((rule) => {
        const fromRule = fromRules.get(rule.id);
        return fromRule && fromRule.enabled !== rule.enabled
          ? { ...rule, enabled: fromRule.enabled }
          : rule;
      });
      if (mapped.some((rule, i) => rule !== item.rules?.[i])) rules = mapped as typeof item.rules;
    }
    if (from.enabled === item.enabled && rules === item.rules) return item;
    changed = true;
    return { ...item, enabled: from.enabled, ...(rules ? { rules } : {}) };
  });
  return changed ? next : items;
}

type FlaggedItem = { enabled?: boolean; rules?: ToggleRuleRow[] };

/** A group or bundle without its on/off flag, and a group's rules without theirs. */
export type WithoutToggleFlags<T extends FlaggedItem> = Omit<T, "enabled" | "rules"> & {
  rules?: Array<Omit<ToggleRuleRow, "enabled">>;
};

/** `item` without its on/off flag (and, for a group, the flags of its rules). */
export function withoutToggleFlags<T extends FlaggedItem>(item: T): WithoutToggleFlags<T> {
  if (!item || typeof item !== "object") return item;
  const { enabled: _own, rules, ...rest } = item;
  if (!Array.isArray(rules)) return rest;
  return {
    ...rest,
    rules: rules.map((rule) => {
      const { enabled: _rule, ...ruleRest } = rule;
      return ruleRest;
    }),
  };
}

const shallowEqualIgnoringEnabled = (
  a: Record<string, unknown>,
  b: Record<string, unknown>
): boolean => {
  const aKeys = Object.keys(a).filter((k) => k !== "enabled");
  const bKeys = Object.keys(b).filter((k) => k !== "enabled");
  return aKeys.length === bKeys.length && aKeys.every((k) => a[k] === b[k]);
};

/** Same group or bundle apart from the flags: other fields are the same objects, rules differ at most by flag. */
function sameIgnoringToggleFlags(a: FlaggedItem, b: FlaggedItem): boolean {
  if (a === b) return true;
  const { rules: rulesA, ...restA } = a;
  const { rules: rulesB, ...restB } = b;
  if (!shallowEqualIgnoringEnabled(restA, restB)) return false;
  if (rulesA === rulesB) return true;
  if (!rulesA || !rulesB || rulesA.length !== rulesB.length) return false;
  return rulesA.every(
    (rule, i) => rule === rulesB[i] || shallowEqualIgnoringEnabled(rule, rulesB[i])
  );
}

function sameListIgnoringToggleFlags(
  a: FlaggedItem[] | undefined,
  b: FlaggedItem[] | undefined
): boolean {
  if (a === b) return true;
  if (!a || !b || a.length !== b.length) return false;
  return a.every((item, i) => sameIgnoringToggleFlags(item, b[i] as FlaggedItem));
}

/**
 * True when `next` differs from `prev` only in the on/off flags of rule groups, rules and bundles.
 * Such a change is view state: it never makes the blueprint dirty and is never saved. Everything
 * else (a shape, an assignment in `shapeRuleGroups`, a rule's expression) counts as an edit.
 */
export function isToggleOnlyChange<
  B extends {
    ruleGroups?: ToggleRuleGroup[];
    ruleBundles?: ToggleRuleBundle[];
  },
>(prev: B | undefined, next: B | undefined): boolean {
  if (prev === next) return true;
  if (!prev || !next) return false;
  const keys = new Set([...Object.keys(prev), ...Object.keys(next)]);
  for (const key of keys) {
    if (key === "ruleGroups" || key === "ruleBundles") continue;
    if ((prev as Record<string, unknown>)[key] !== (next as Record<string, unknown>)[key]) {
      return false;
    }
  }
  return (
    sameListIgnoringToggleFlags(prev.ruleGroups, next.ruleGroups) &&
    sameListIgnoringToggleFlags(prev.ruleBundles, next.ruleBundles)
  );
}
