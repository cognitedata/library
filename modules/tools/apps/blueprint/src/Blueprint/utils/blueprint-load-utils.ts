import type { BlueprintDefinition } from "@/Blueprint/typings";
import { keepOnScreenOrder } from "@/Blueprint/utils/list-order";
import type { RuleToggleSnapshot } from "@/Blueprint/utils/rule-toggle-storage";
import { reconcileToggleHierarchy } from "@/Blueprint/utils/rule-toggle-utils";
import type { OrnateExport } from "@/ornate";
import { flattenOrnateExport } from "@/ornate/ornate";

const DEFAULT_INCOMPLETE_SHAPE_MIN_BASELINE = 50;
const DEFAULT_INCOMPLETE_SHAPE_RATIO = 0.95;

/** Flat count of canvas shapes in an ornate export tree (roots + descendants). */
export function countFlatOrnateShapes(shapes: OrnateExport | undefined): number {
  return flattenOrnateExport(shapes || []).length;
}

const storedFlag = (
  record: Record<string, boolean> | undefined,
  id: string
): boolean | undefined =>
  record && Object.hasOwn(record, id) && typeof record[id] === "boolean" ? record[id] : undefined;

/**
 * Decide which rule groups, bundles and rules are switched on when a definition is applied. The
 * flags saved with the blueprint are never trusted: on/off is view state of this user.
 *
 * - First load (or blueprint switch): the state this user left on this blueprint (`stored`).
 *   Stored ids are restored, ids it does not know start off, ids that no longer exist are ignored.
 *   With nothing stored (first ever open, or the store cannot be read) everything starts off.
 * - Same-blueprint refetch (e.g. post-save invalidation): merges current live Recoil state so
 *   user toggles survive the React Query cache invalidation. Groups/rules/bundles Recoil does not
 *   hold take the stored state, else start off: one that only the server has was added by someone
 *   else (the server's flag says nothing about this user's view). What this tab created itself
 *   is in the live source (see `mergeLiveRuleToggleSource`) and so stays as it started: on.
 *
 * Exported as a pure function so regression tests import the real logic rather than
 * re-implementing it. Re-implementing it in tests defeats the lock.
 *
 * @param definition  - Fresh server-side definition to apply defaults to
 * @param liveBlueprint - Current Recoil state (may be undefined on very first load)
 * @param isFirstLoad   - True when this is the first load or a blueprint switch
 * @param stored        - What this user last chose on this blueprint (see rule-toggle-storage.ts)
 */
export function applyDefaultEnableToBlueprint(
  definition: BlueprintDefinition,
  liveBlueprint: BlueprintDefinition | null | undefined,
  isFirstLoad: boolean,
  stored?: RuleToggleSnapshot | null
): BlueprintDefinition {
  // A refetch keeps the order on screen for the groups, bundles and rules it already shows.
  const live = isFirstLoad ? undefined : liveBlueprint;
  const groups = keepOnScreenOrder(definition.ruleGroups || [], live?.ruleGroups);
  const bundles = keepOnScreenOrder(definition.ruleBundles || [], live?.ruleBundles);
  if (groups.length === 0 && bundles.length === 0) return definition;

  const applied: BlueprintDefinition = {
    ...definition,
    ruleGroups: groups.map((g) => {
      const currGroup = isFirstLoad
        ? undefined
        : liveBlueprint?.ruleGroups?.find((cg) => cg.id === g.id);
      const storedGroup = storedFlag(stored?.groups, g.id);
      const enabled = isFirstLoad
        ? (storedGroup ?? false)
        : (currGroup?.enabled ?? storedGroup ?? false);
      return {
        ...g,
        enabled,
        rules: keepOnScreenOrder(g.rules || [], currGroup?.rules).map((r) => {
          const currRule = currGroup?.rules?.find((cr) => cr.id === r.id);
          const storedRule = storedFlag(stored?.rules, r.id);
          const ruleEnabled = isFirstLoad
            ? (storedRule ?? false)
            : (currRule?.enabled ?? storedRule ?? false);
          return { ...r, enabled: ruleEnabled };
        }),
      };
    }),
    ruleBundles: bundles.map((b) => {
      const currBundle = isFirstLoad
        ? undefined
        : liveBlueprint?.ruleBundles?.find((cb) => cb.id === b.id);
      const storedBundle = storedFlag(stored?.bundles, b.id);
      const bundleEnabled = isFirstLoad
        ? (storedBundle ?? false)
        : (currBundle?.enabled ?? storedBundle ?? false);
      return { ...b, enabled: bundleEnabled };
    }),
  };

  const reconciled = reconcileToggleHierarchy(applied.ruleGroups || [], applied.ruleBundles || []);

  if (
    reconciled.ruleGroups === applied.ruleGroups &&
    reconciled.ruleBundles === applied.ruleBundles
  ) {
    return applied;
  }

  return {
    ...applied,
    ruleGroups: reconciled.ruleGroups,
    ruleBundles: reconciled.ruleBundles,
  };
}

/**
 * The blueprint a refetch takes its on/off flags from. Recoil is the one source of those flags;
 * the snapshots of a structural save (`extras`) only supply what Recoil does not hold yet: a group
 * or bundle created a moment ago, a rule added to a group. Without this a snapshot taken before a
 * later toggle would flip the toggle back.
 */
export function mergeLiveRuleToggleSource(
  recoil: BlueprintDefinition | undefined,
  ...extras: Array<BlueprintDefinition | null | undefined>
): BlueprintDefinition | undefined {
  const sources = extras.filter((e): e is BlueprintDefinition => e != null);
  const base = recoil ?? sources.shift();
  if (!base) return undefined;
  let ruleGroups = base.ruleGroups;
  let ruleBundles = base.ruleBundles;
  for (const extra of sources) {
    ruleGroups = addMissingGroups(ruleGroups, extra.ruleGroups);
    ruleBundles = addMissingBundles(ruleBundles, extra.ruleBundles);
  }
  return ruleGroups === base.ruleGroups && ruleBundles === base.ruleBundles
    ? base
    : { ...base, ruleGroups, ruleBundles };
}

function addMissingGroups(
  have: BlueprintDefinition["ruleGroups"],
  extra: BlueprintDefinition["ruleGroups"]
): BlueprintDefinition["ruleGroups"] {
  if (!extra?.length) return have;
  let next = have ?? [];
  let changed = false;
  for (const group of extra) {
    const held = next.find((g) => g.id === group.id);
    if (!held) {
      next = [...next, group];
      changed = true;
      continue;
    }
    const heldRuleIds = new Set((held.rules ?? []).map((r) => r.id));
    const missing = (group.rules ?? []).filter((r) => !heldRuleIds.has(r.id));
    if (missing.length > 0) {
      next = next.map((g) => (g === held ? { ...g, rules: [...(g.rules ?? []), ...missing] } : g));
      changed = true;
    }
  }
  return changed ? next : have;
}

function addMissingBundles(
  have: BlueprintDefinition["ruleBundles"],
  extra: BlueprintDefinition["ruleBundles"]
): BlueprintDefinition["ruleBundles"] {
  const missing = (extra ?? []).filter((b) => !(have ?? []).some((h) => h.id === b.id));
  return missing.length > 0 ? [...(have ?? []), ...missing] : have;
}

export function countBlueprintRules(blueprint: BlueprintDefinition): number {
  return (blueprint.ruleGroups || []).reduce((s, rg) => s + (rg.rules?.length ?? 0), 0);
}

export function shapeHasRuleGroupAssignments(blueprint: BlueprintDefinition): boolean {
  return Object.values(blueprint.shapeRuleGroups || {}).some(
    (ids) => Array.isArray(ids) && ids.length > 0
  );
}

/**
 * True when a save would persist rule groups with zero rules while shapes still reference
 * those groups (429 partial load) or a prior snapshot had rules (would wipe DMS content).
 */
/**
 * True when a save would persist far fewer canvas shapes than DMS or a prior snapshot had
 * (partial load, PDF/canvas not finished, or 429 incomplete fetch).
 */
export function isIncompleteShapeSave(
  exportFlatCount: number,
  baselineFlatCount: number | undefined | null,
  options?: { minBaseline?: number; ratio?: number }
): boolean {
  const minBaseline = options?.minBaseline ?? DEFAULT_INCOMPLETE_SHAPE_MIN_BASELINE;
  const ratio = options?.ratio ?? DEFAULT_INCOMPLETE_SHAPE_RATIO;
  if (baselineFlatCount == null || baselineFlatCount <= minBaseline) {
    return false;
  }
  return exportFlatCount < baselineFlatCount * ratio;
}

/** Highest trustworthy flat shape count from network load and/or in-memory snapshots. */
export function maxFlatShapeBaseline(
  ...counts: Array<number | undefined | null>
): number | undefined {
  const valid = counts.filter(
    (n): n is number => n != null && n > DEFAULT_INCOMPLETE_SHAPE_MIN_BASELINE
  );
  return valid.length > 0 ? Math.max(...valid) : undefined;
}

export function isIncompleteRuleGraphSave(
  blueprint: BlueprintDefinition,
  priorSnapshot?: BlueprintDefinition | null
): boolean {
  const totalRules = countBlueprintRules(blueprint);
  if (totalRules > 0) return false;
  if ((blueprint.ruleGroups?.length ?? 0) === 0) return false;
  if (shapeHasRuleGroupAssignments(blueprint)) return true;
  if (priorSnapshot && countBlueprintRules(priorSnapshot) > 0) return true;
  return false;
}

/** True when pending toggle snapshot belongs to the active blueprint (missing externalId is OK). */
export function pendingRuleGraphMatchesBlueprint(
  pending: BlueprintDefinition | null | undefined,
  base: BlueprintDefinition,
  blueprintKey?: string
): boolean {
  if (!pending) return false;
  const baseId = base.externalId ?? blueprintKey;
  const pendingId = pending.externalId ?? blueprintKey;
  if (!baseId || !pendingId) return true;
  return baseId === pendingId;
}

/**
 * A save/merge base plus the structure of the drawer's pending rule graph (a structural change
 * Recoil has not caught up with). The base is Recoil's, the live state: it keeps everything it
 * holds, shape assignments included, and the pending graph only adds the groups, rules and bundles
 * it lacks. The on/off flags are never saved.
 */
export function mergePendingRuleGraphOntoBlueprint(
  base: BlueprintDefinition,
  pending: BlueprintDefinition | null | undefined,
  blueprintKey?: string
): BlueprintDefinition {
  if (!pending || !pendingRuleGraphMatchesBlueprint(pending, base, blueprintKey)) {
    return base;
  }
  return {
    ...(mergeLiveRuleToggleSource(base, pending) ?? base),
    externalId: base.externalId ?? pending.externalId ?? blueprintKey,
  };
}
