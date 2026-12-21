import {
  formatRuleExpressionProperty,
  normaliseRuleExpression,
} from "@/Blueprint/utils/compileRuleExpression";
import { type RuleExpr, tryParseRuleExpression } from "@/Blueprint/utils/ruleExpressionAst";

function quoteString(value: string): string {
  return `"${value.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
}

function serializeWithQuotedLiterals(expr: RuleExpr, bindingSet: ReadonlySet<string>): string {
  switch (expr.kind) {
    case "literal":
      return typeof expr.value === "string" ? quoteString(expr.value) : String(expr.value);
    case "ident":
      return formatRuleExpressionProperty(expr.name);
    case "unary":
      return `not ${serializeWithQuotedLiterals(expr.expr, bindingSet)}`;
    case "call":
      return `${expr.name}(${expr.args.map((a) => serializeWithQuotedLiterals(a, bindingSet)).join(", ")})`;
    case "binary": {
      if (
        (expr.op === "==" || expr.op === "!=") &&
        expr.left.kind === "ident" &&
        expr.right.kind === "ident"
      ) {
        if (bindingSet.has(expr.left.name) && !bindingSet.has(expr.right.name)) {
          return `${formatRuleExpressionProperty(expr.left.name)} ${expr.op} ${quoteString(expr.right.name)}`;
        }
        if (bindingSet.has(expr.right.name) && !bindingSet.has(expr.left.name)) {
          return `${quoteString(expr.left.name)} ${expr.op} ${formatRuleExpressionProperty(expr.right.name)}`;
        }
      }
      const left = serializeWithQuotedLiterals(expr.left, bindingSet);
      const right = serializeWithQuotedLiterals(expr.right, bindingSet);
      return `${left} ${expr.op} ${right}`;
    }
  }
}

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

  const normalized = normaliseRuleExpression(trimmed);
  const ast = tryParseRuleExpression(normalized);
  if (!ast) return normalized;
  return serializeWithQuotedLiterals(ast, new Set(bindingPropertyNames));
}
