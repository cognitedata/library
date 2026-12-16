import type { Rule, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { isRelationRuleGroup, ruleHasRelationBinding } from "@/Blueprint/utils/relation-rule-parse";

/** Resolve rule definition for a fired eval segment (relation segments often lack fill on the segment). */
export function findMatchingRuleForAlertSegment(
  segment: RuleOutput,
  group: RuleGroup | undefined
): Rule<RuleOutput> | undefined {
  if (!group?.rules?.length) return undefined;
  if (segment.expression) {
    const byExpr = group.rules.find((r) => r.expression === segment.expression);
    if (byExpr) return byExpr;
  }
  if (isRelationRuleGroup(group)) {
    return group.rules.find(ruleHasRelationBinding) ?? group.rules[0];
  }
  return undefined;
}

/**
 * Fill used for sidebar / alert tier checks. Relation eval strips fill from segments;
 * fall back to the rule group's configured output fill.
 */
export function effectiveFillForAlertSegment(
  segment: RuleOutput,
  group: RuleGroup | undefined,
  rule: Rule<RuleOutput> | undefined
): string | undefined {
  if (segment.fill) return segment.fill;
  if (group && isRelationRuleGroup(group)) {
    return rule?.output?.fill ?? group.rules?.find(ruleHasRelationBinding)?.output?.fill;
  }
  return undefined;
}
