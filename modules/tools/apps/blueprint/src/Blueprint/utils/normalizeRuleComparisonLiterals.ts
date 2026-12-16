import {
  RULE_EXPRESSION_IDENT,
  normaliseRuleExpression,
} from "@/Blueprint/utils/compileRuleExpression";

/**
 * Persist-time normalisation for AI-authored expressions (e.g. `name == KA` → `name == "KA"`).
 * Skips operands that are already quoted, numeric, or binding property names.
 */
export function normalizeRuleComparisonLiterals(
  expression: string,
  bindingPropertyNames: string[] = []
): string {
  const trimmed = expression.trim();
  if (!trimmed) return trimmed;

  let normalized = normaliseRuleExpression(trimmed);
  const bindingSet = new Set(bindingPropertyNames);
  const ident = RULE_EXPRESSION_IDENT;
  const comparisonRe = new RegExp(`(\\b${ident}\\b)\\s*(==|!=)\\s*(\\b${ident}\\b)`, "g");

  normalized = normalized.replace(
    comparisonRe,
    (match, left: string, op: string, right: string) => {
      if (bindingSet.has(left) && !bindingSet.has(right) && Number.isNaN(Number(right))) {
        return `${left} ${op} "${right}"`;
      }
      if (bindingSet.has(right) && !bindingSet.has(left) && Number.isNaN(Number(left))) {
        return `"${left}" ${op} ${right}`;
      }
      return match;
    }
  );

  return normalized;
}
