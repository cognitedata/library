import {
  type RuleOperator,
  SYMBOL_TO_OPERATOR,
} from "@/Blueprint/RuleGroupDrawer/ruleGroupRuleOperators";
import { needsBracketedRuleProperty } from "@/Blueprint/utils/compileRuleExpression";

function unquoteString(raw: string): string {
  let t = raw.trim();
  if ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))) {
    t = t.slice(1, -1);
  }
  return t;
}

function escapeRegExp(raw: string): string {
  return raw.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export function propertyReferencePattern(property: string): string {
  if (needsBracketedRuleProperty(property)) {
    return `\\[${escapeRegExp(property)}\\]`;
  }
  return escapeRegExp(property);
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
  const propPat = propertyReferencePattern(property);
  const betweenPart = expr.match(
    new RegExp(`^${propPat}\\s*>=\\s*(.+?)\\s*(?:&&|and)\\s*${propPat}\\s*<=\\s*(.+)$`, "i")
  );
  if (betweenPart) {
    const low = parseComparisonOperandToken(betweenPart[1] ?? "");
    const high = parseComparisonOperandToken(betweenPart[2] ?? "");
    if (!low || !high) return null;
    return { operator: "between", value: low, valueMax: high };
  }
  const m = expr.match(new RegExp(`^${propPat}\\s*(===|==|>=|<=|>|<|!=)\\s*(.*)$`, "i"));
  if (!m) return null;
  const sym = m[1] === "===" ? "==" : m[1];
  const op = SYMBOL_TO_OPERATOR[sym];
  if (!op) return null;
  const value = parseComparisonOperandToken(m[2] ?? "");
  if (!value) return null;
  return { operator: op, value };
}
