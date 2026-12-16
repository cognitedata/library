/** Longest operators first; comparisons and logic only (matches rule editor output). */
const OP_PATTERN = /\s*(===|!==|<=|>=|==|!=|&&|\|\||<|>)\s*/g;

const SYMBOL_OPERATORS: Record<string, string> = {
  "!=": "≠",
  "==": "=",
  "===": "≡",
  "!==": "≢",
  "<=": "≤",
  ">=": "≥",
};

function insertSpacesAroundOperators(expr: string): string {
  const trimmed = expr.trim();
  if (!trimmed) return "";
  return trimmed
    .replace(OP_PATTERN, (_, op: string) => ` ${op} `)
    .replace(/\s+/g, " ")
    .trim();
}

function shouldHumanizeToken(token: string): boolean {
  if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(token)) return false;
  if (/^(true|false|null|undefined|NaN|and|or)$/i.test(token)) return false;
  if (/[a-z][A-Z]/.test(token)) return true;
  if (token.includes("_")) return true;
  return false;
}

function humanizeIdentifier(token: string): string {
  const spaced = token
    .replace(/_/g, " ")
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2");
  return spaced
    .split(/\s+/)
    .filter(Boolean)
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1).toLowerCase())
    .join(" ");
}

function mapToken(token: string): string {
  if (SYMBOL_OPERATORS[token]) {
    return SYMBOL_OPERATORS[token];
  }
  if (token === "&&") return "and";
  if (token === "||") return "or";
  if (shouldHumanizeToken(token)) {
    return humanizeIdentifier(token);
  }
  return token;
}

/**
 * Turns compact rule expressions into readable sidebar copy
 * (spaced operators, camelCase → words, line-wrap friendly — storage stays unchanged).
 */
export function formatRuleExpressionLabel(expression: string | undefined | null): string {
  if (expression == null || expression.trim() === "") {
    return "";
  }
  const spaced = insertSpacesAroundOperators(expression);
  return spaced.split(" ").map(mapToken).join(" ");
}

const AGG_SUFFIX_LABEL: Record<string, string> = {
  _any: "any where",
  _all: "all where",
  _none: "none where",
  _count: "count",
  _min: "min",
  _max: "max",
};

/** ANY/ALL label fragment; distinguishes `== false` / `== 0` from positive cases when a filter is present. */
function relationAnyAllAggLabel(
  expression: string,
  prop: string,
  suffix: "_any" | "_all",
  hasFilter: boolean
): string {
  if (!hasFilter) {
    return AGG_SUFFIX_LABEL[suffix];
  }
  const boolMatch = expression.match(
    new RegExp(`${prop}${suffix}\\s*(==|!=)\\s*(false|0|true|1)\\b`)
  );
  if (!boolMatch) {
    return AGG_SUFFIX_LABEL[suffix];
  }
  const [, op, val] = boolMatch;
  const isFalseLiteral = val === "false" || val === "0";
  const isTrueLiteral = val === "true" || val === "1";
  if (op === "==" && isFalseLiteral) {
    return suffix === "_any" ? "none where" : "not all where";
  }
  if (op === "!=" && isTrueLiteral) {
    return suffix === "_any" ? "none where" : "not all where";
  }
  // `!= false` / `== true` / no explicit bool → positive label
  return AGG_SUFFIX_LABEL[suffix];
}

/**
 * For relation rules, produces a human-readable label that includes the filter condition.
 * Example: "Activities: any where Status = Overdue"
 * Handles multiple relation conditions (e.g., "Activities: count > 5 and Activities: any where Status = Overdue")
 * Falls back to formatRuleExpressionLabel for non-relation expressions.
 */
export function formatRuleLabel(
  expression: string | undefined | null,
  propertyBinding?: Array<{
    relationType?: string;
    property?: string;
    relationFilterCondition?: string;
  }> | null
): string {
  if (!expression?.trim()) return "";

  const relBindings =
    propertyBinding?.filter((b) => b.relationType === "reverse_direct" && b.property) || [];

  if (relBindings.length === 0) {
    return formatRuleExpressionLabel(expression);
  }

  // Try to format each relation binding found in the expression
  const labels: string[] = [];

  for (const relBinding of relBindings) {
    const prop = relBinding.property ?? "";
    if (!prop) continue;
    for (const [suffix, aggLabel] of Object.entries(AGG_SUFFIX_LABEL)) {
      if (!expression.includes(`${prop}${suffix}`)) continue;
      const hasFilter = Boolean(relBinding.relationFilterCondition);
      const resolvedAggLabel =
        suffix === "_any" || suffix === "_all"
          ? relationAnyAllAggLabel(expression, prop, suffix, hasFilter)
          : aggLabel;
      const base = `${humanizeIdentifier(prop)}: ${resolvedAggLabel}`;

      // Show filter condition if present (for all agg types: ANY, ALL, COUNT, MIN, MAX)
      if (relBinding.relationFilterCondition) {
        const condLabel = formatRuleExpressionLabel(relBinding.relationFilterCondition);
        // For ANY/ALL: filter is the only part; for COUNT/MIN/MAX: append filter to threshold if present
        if (suffix === "_any" || suffix === "_all" || suffix === "_none") {
          labels.push(`${base} ${condLabel}`);
        } else {
          // COUNT/MIN/MAX with filter: show threshold then filter
          const thresholdMatch = expression.match(
            new RegExp(`${prop}${suffix}\\s*(==|!=|>=|<=|>|<)\\s*(\\S+)(?=\\s|$)`)
          );
          if (thresholdMatch) {
            const opLabel = SYMBOL_OPERATORS[thresholdMatch[1]] ?? thresholdMatch[1];
            labels.push(`${base} ${opLabel} ${thresholdMatch[2]?.trim()} where ${condLabel}`);
          } else {
            labels.push(`${base} where ${condLabel}`);
          }
        }
      } else {
        // No filter: show threshold for COUNT/MIN/MAX, base label for ANY/ALL
        const thresholdMatch = expression.match(
          new RegExp(`${prop}${suffix}\\s*(==|!=|>=|<=|>|<)\\s*(\\S+)(?=\\s|$)`)
        );
        if (thresholdMatch) {
          const opLabel = SYMBOL_OPERATORS[thresholdMatch[1]] ?? thresholdMatch[1];
          labels.push(`${base} ${opLabel} ${thresholdMatch[2]?.trim()}`);
        } else {
          labels.push(base);
        }
      }
      // No break — continue checking remaining suffixes for this binding
      // so multi-condition rules (e.g. COUNT + ANY) show all conditions in the label.
    }
  }

  if (labels.length > 0) {
    return labels.join(" and ");
  }

  return formatRuleExpressionLabel(expression);
}

/** Rule sidebar / report label: explicit name wins, else humanized expression. */
export function resolveRuleDisplayName(
  name: string | undefined | null,
  expression: string,
  propertyBinding?: Array<{
    relationType?: string;
    property?: string;
    relationFilterCondition?: string;
  }> | null
): string | undefined {
  const trimmed = name?.trim();
  if (trimmed) return trimmed;
  const fromExpression = formatRuleLabel(expression, propertyBinding);
  return fromExpression.trim() || undefined;
}
