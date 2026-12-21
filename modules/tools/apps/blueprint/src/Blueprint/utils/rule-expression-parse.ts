import {
  type RuleOperator,
  SYMBOL_TO_OPERATOR,
} from "@/Blueprint/RuleGroupDrawer/ruleGroupRuleOperators";
import { normaliseRuleExpression } from "@/Blueprint/utils/compileRuleExpression";
import {
  extractSingleComparison,
  tryParseRuleExpression,
} from "@/Blueprint/utils/ruleExpressionAst";

function unquoteString(raw: string): string {
  let t = raw.trim();
  if ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))) {
    t = t.slice(1, -1);
  }
  return t;
}

/** Parse a comparison operand: quoted string, or remainder up to `and`/`or`/end. */
export function parseComparisonOperandToken(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  if (trimmed.startsWith('"')) {
    let i = 1;
    let value = "";
    while (i < trimmed.length) {
      if (trimmed[i] === "\\" && i + 1 < trimmed.length) {
        value += trimmed[i + 1];
        i += 2;
        continue;
      }
      if (trimmed[i] === '"') {
        return value;
      }
      value += trimmed[i];
      i += 1;
    }
    return null;
  }
  if (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length >= 2) {
    return trimmed.slice(1, -1);
  }
  const remainder = trimmed.match(/^(.+?)(?=\s+(?:and|or)\b|$)/i);
  return remainder ? unquoteString(remainder[1].trim()) : null;
}

export function parsePropertyComparison(
  expr: string,
  property: string
): { operator: RuleOperator; value: string; valueMax?: string } | null {
  const ast = tryParseRuleExpression(expr) ?? tryParseRuleExpression(normaliseRuleExpression(expr));
  if (!ast) return null;

  if (ast.kind === "binary" && ast.op === "and") {
    const left = extractSingleComparison(ast.left);
    const right = extractSingleComparison(ast.right);
    if (
      left &&
      right &&
      left.property === property &&
      right.property === property &&
      left.op === ">=" &&
      right.op === "<="
    ) {
      const low = String(left.value);
      const high = String(right.value);
      if (low && high) return { operator: "between", value: low, valueMax: high };
    }
    return null;
  }

  const cmp = extractSingleComparison(ast);
  if (!cmp || cmp.property !== property) return null;
  const op = SYMBOL_TO_OPERATOR[cmp.op];
  if (!op) return null;
  const value = String(cmp.value);
  return value ? { operator: op, value } : null;
}
