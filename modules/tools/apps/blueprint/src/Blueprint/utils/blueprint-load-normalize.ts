import type { BlueprintDefinition } from "@/Blueprint/typings";
import { numberRuleGraph } from "@/Blueprint/utils/rule-graph-order";
import { type ViewKinds, applyRuleScope } from "@/Blueprint/utils/rule-targeting";

/** The kind of every rule view, when it is known (null or undefined: not known). */
export type KnownViewKinds = NonNullable<ViewKinds> | null | undefined;

/**
 * A definition the way a load gives it to the app: order is the position (`numberRuleGraph`, what a
 * save writes and the next load reads back) and, when the rule views' kinds are known, the scope as
 * the app keeps it (`applyRuleScope`: lost tags recovered, linked shapes' assignments derived).
 *
 * The load applies this to what DMS returns; the local draft compares through it, so a difference
 * that is only one of these repairs never counts as a change. Idempotent; returns `definition`
 * itself when nothing changes.
 */
export function normalizeAsLoaded<D extends BlueprintDefinition>(
  definition: D,
  kinds?: KnownViewKinds
): { definition: D; repaired: string[] } {
  const ordered = numberRuleGraph(definition.ruleGroups, definition.ruleBundles);
  let next: D =
    ordered.ruleGroups === definition.ruleGroups && ordered.ruleBundles === definition.ruleBundles
      ? definition
      : { ...definition, ruleGroups: ordered.ruleGroups, ruleBundles: ordered.ruleBundles };
  if (!kinds) return { definition: next, repaired: [] };

  const scoped = applyRuleScope(next, kinds);
  if (scoped.ruleGroups !== next.ruleGroups || scoped.shapeRuleGroups !== next.shapeRuleGroups) {
    next = { ...next, ruleGroups: scoped.ruleGroups, shapeRuleGroups: scoped.shapeRuleGroups };
  }
  return { definition: next, repaired: scoped.repaired };
}
