import { type RuleExpr, parseRuleExpression } from "@/Blueprint/utils/ruleExpressionAst";

export type RuleExpressionContext = Record<string, string | number | boolean>;
export type RuleExpressionEvaluator = (context: RuleExpressionContext) => unknown;

const expressionCache = new Map<string, RuleExpressionEvaluator>();

/** Identifier token in rule expressions (includes `/` for `N/A`). */
export const RULE_EXPRESSION_IDENT = String.raw`[a-zA-Z_][a-zA-Z0-9_/]*`;

const SIMPLE_EXPRESSION_IDENT = /^[a-zA-Z_][a-zA-Z0-9_/]*$/;

const RESERVED_EXPRESSION_IDENTIFIERS = new Set([
  "and",
  "or",
  "not",
  "true",
  "false",
  "null",
  "undefined",
  "Num",
  "Str",
  "test",
]);

const COMPARISON_OPERATORS = ["==", "!=", ">=", "<=", ">", "<"] as const;

const BOOLEAN_BOUNDARY_RE = /\s+(?:and|or|not)\b|\)|$/i;

/** True when a property name must be bracketed in expressions (`Material Group`, etc.). */
export function needsBracketedRuleProperty(property: string): boolean {
  return property.length > 0 && !SIMPLE_EXPRESSION_IDENT.test(property);
}

/** Bracketed property reference for rule expressions when the name contains spaces/special chars. */
export function formatRuleExpressionProperty(property: string): string {
  return needsBracketedRuleProperty(property) ? `[${property}]` : property;
}

/** Quote non-numeric rule comparison values for unambiguous parsing. */
export function formatRuleExpressionValue(value: string): string {
  const trimmed = value.trim();
  if (trimmed === "") return trimmed;
  const numVal = Number(trimmed);
  if (Number.isFinite(numVal) && trimmed !== "") return trimmed;
  return `"${trimmed.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
}

/** Remove quoted string literals before identifier scans (avoids `N/A` inside quotes). */
export function stripQuotedRuleExpressionLiterals(expr: string): string {
  return expr.replace(/"[^"]*"|'[^']*'/g, " ");
}

function splitRuleExpressionByQuotesAndBrackets(
  expr: string
): Array<{ protected: boolean; value: string }> {
  const segments: Array<{ protected: boolean; value: string }> = [];
  let i = 0;
  while (i < expr.length) {
    const ch = expr[i];
    if (ch === '"' || ch === "'") {
      const quote = ch;
      let j = i + 1;
      while (j < expr.length && expr[j] !== quote) {
        j += 1;
      }
      segments.push({ protected: true, value: expr.slice(i, j + 1) });
      i = j + 1;
    } else if (ch === "[") {
      let j = i + 1;
      while (j < expr.length && expr[j] !== "]") {
        j += 1;
      }
      segments.push({ protected: true, value: expr.slice(i, j + 1) });
      i = j + 1;
    } else {
      let j = i;
      while (j < expr.length && expr[j] !== '"' && expr[j] !== "'" && expr[j] !== "[") {
        j += 1;
      }
      segments.push({ protected: false, value: expr.slice(i, j) });
      i = j;
    }
  }
  return segments;
}

/**
 * Replace known property names that contain spaces/special chars with `[name]` outside quotes.
 * Longest names first to avoid partial replacements.
 */
export function bracketizeKnownProperties(
  expr: string,
  propertyNames: ReadonlyArray<string>
): string {
  if (!propertyNames.length) return expr;
  const toBracket = [...new Set(propertyNames.filter(Boolean))]
    .filter((name) => needsBracketedRuleProperty(name))
    .sort((a, b) => b.length - a.length);
  if (!toBracket.length) return expr;

  const segments = splitRuleExpressionByQuotesAndBrackets(expr);
  for (const segment of segments) {
    if (segment.protected) continue;
    let text = segment.value;
    for (const name of toBracket) {
      const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      text = text.replace(new RegExp(escaped, "g"), `[${name}]`);
    }
    segment.value = text;
  }
  return segments.map((s) => s.value).join("");
}

function parseComparisonOperandTokens(raw: string): string[] {
  const trimmed = raw.trim();
  const bracketed = trimmed.match(/^\[([^\]]*)\]$/);
  if (bracketed) return [bracketed[1].trim()];
  const doubleQuoted = trimmed.match(/^"([^"]*)"$/);
  if (doubleQuoted) return [doubleQuoted[1]];
  const singleQuoted = trimmed.match(/^'([^']*)'$/);
  if (singleQuoted) return [singleQuoted[1]];
  const identRe = new RegExp(`\\b${RULE_EXPRESSION_IDENT}\\b`, "g");
  return trimmed.match(identRe) || [];
}

function quoteUnquotedComparisonOperands(expr: string): string {
  let result = expr;
  for (const op of COMPARISON_OPERATORS) {
    const escapedOp = op.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const re = new RegExp(`(${escapedOp})\\s+([^\\s].*?)(?=${BOOLEAN_BOUNDARY_RE.source})`, "gi");
    result = result.replace(re, (match, operator: string, operand: string) => {
      const trimmed = operand.trim();
      if (!trimmed) return match;
      if (trimmed.startsWith('"') || trimmed.startsWith("'")) return `${operator} ${trimmed}`;
      if (trimmed.startsWith("[") && trimmed.endsWith("]")) return `${operator} ${trimmed}`;
      if (SIMPLE_EXPRESSION_IDENT.test(trimmed)) return `${operator} ${trimmed}`;
      const numVal = Number(trimmed);
      if (trimmed !== "" && Number.isFinite(numVal)) return `${operator} ${trimmed}`;
      const escaped = trimmed.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
      return `${operator} "${escaped}"`;
    });
  }
  return result;
}

/**
 * A gradient expression (`min <= x <= max`) as its two comparisons; any other expression as itself.
 * The chained form is not something the parser or the operand quoting understands (it would read
 * `x <= max` as one text literal), so every reader of an expression splits it first.
 */
export function comparisonParts(expr: string): string[] {
  if (/[()]|\b(?:and|or|not)\b|&&|\|\|/i.test(expr)) return [expr];
  const parts = expr.split(/\s*<=\s*/);
  if (parts.length !== 3 || parts.some((part) => !part.trim())) return [expr];
  const [low, middle, high] = parts.map((part) => part.trim());
  return [`${low} <= ${middle}`, `${middle} <= ${high}`];
}

export function extractExpressionPropertyReferences(expr: string): string[] {
  const halves = comparisonParts(expr);
  if (halves.length > 1) return [...new Set(halves.flatMap(extractExpressionPropertyReferences))];
  const normalized = normaliseRuleExpression(expr);
  const stripped = stripQuotedRuleExpressionLiterals(normalized);
  const refs: string[] = [];
  const bracketRe = /\[([^\]]*)\]/g;
  for (const m of stripped.matchAll(bracketRe)) {
    refs.push(m[1].trim());
  }
  const withoutBrackets = stripped.replace(bracketRe, " ");
  const identRe = new RegExp(`\\b${RULE_EXPRESSION_IDENT}\\b`, "g");
  refs.push(...(withoutBrackets.match(identRe) || []));
  return refs;
}

const COMPARISON_OPS = new Set<string>(COMPARISON_OPERATORS);

function collectComparisonLiteralsFromAst(
  expr: RuleExpr,
  bindingPropertyNames: ReadonlySet<string>,
  literals: Set<string>
): void {
  switch (expr.kind) {
    case "binary":
      if (COMPARISON_OPS.has(expr.op)) {
        collectComparisonLiteralFromSides(expr.left, expr.right, bindingPropertyNames, literals);
      } else {
        collectComparisonLiteralsFromAst(expr.left, bindingPropertyNames, literals);
        collectComparisonLiteralsFromAst(expr.right, bindingPropertyNames, literals);
      }
      break;
    case "unary":
      collectComparisonLiteralsFromAst(expr.expr, bindingPropertyNames, literals);
      break;
    case "call":
      for (const arg of expr.args) {
        collectComparisonLiteralsFromAst(arg, bindingPropertyNames, literals);
      }
      break;
    default:
      break;
  }
}

function collectComparisonLiteralFromSides(
  left: RuleExpr,
  right: RuleExpr,
  bindingPropertyNames: ReadonlySet<string>,
  literals: Set<string>
): void {
  if (left.kind === "ident" && bindingPropertyNames.has(left.name)) {
    if (right.kind === "ident" && !bindingPropertyNames.has(right.name)) {
      literals.add(right.name);
    }
  } else if (right.kind === "ident" && bindingPropertyNames.has(right.name)) {
    if (left.kind === "ident" && !bindingPropertyNames.has(left.name)) {
      literals.add(left.name);
    }
  }
}

/** Regex fallback when AST parse fails (legacy layered comparison scan). */
function collectComparisonLiteralOperandsRegex(
  expression: string,
  bindingPropertyNames: ReadonlySet<string>
): Set<string> {
  const literals = new Set<string>();
  const normalized = normaliseRuleExpression(expression);
  const bracketIdent = String.raw`\[([^\]]*)\]`;
  const comparisonRe = new RegExp(
    `(?:(\\b${RULE_EXPRESSION_IDENT}\\b)|${bracketIdent}|"([^"]*)"|'([^']*)')\\s*(==|!=|>=|<=|>|<)\\s*(?:${bracketIdent}|"([^"]*)"|'([^']*)'|((?:\\b${RULE_EXPRESSION_IDENT}\\b\\s*)+))`,
    "g"
  );

  for (const m of normalized.matchAll(comparisonRe)) {
    const leftIdent = m[1];
    const leftBracket = m[2];
    const leftQuoted = m[3] ?? m[4];
    const rightBracket = m[6];
    const rightQuoted = m[7] ?? m[8];
    const rightIdentGroup = m[9];

    const leftTokens = leftIdent
      ? [leftIdent]
      : leftBracket != null
        ? [leftBracket.trim()]
        : leftQuoted != null
          ? [leftQuoted]
          : [];
    const rightTokens =
      rightBracket != null
        ? [rightBracket.trim()]
        : rightQuoted != null
          ? [rightQuoted]
          : parseComparisonOperandTokens(rightIdentGroup ?? "");

    if (leftTokens.length === 1 && bindingPropertyNames.has(leftTokens[0])) {
      for (const token of rightTokens) {
        if (!bindingPropertyNames.has(token)) literals.add(token);
      }
    } else if (
      rightTokens.length === 1 &&
      bindingPropertyNames.has(rightTokens[0]) &&
      leftTokens.length === 1
    ) {
      if (!bindingPropertyNames.has(leftTokens[0])) literals.add(leftTokens[0]);
    }
  }

  return literals;
}

/** Unquoted / quoted comparison literals (e.g. `Active`, `N/A`, `"EDD N/A"`). */
export function collectComparisonLiteralOperands(
  expression: string,
  bindingPropertyNames: ReadonlySet<string>
): Set<string> {
  const halves = comparisonParts(expression);
  if (halves.length > 1) {
    return new Set(
      halves.flatMap((half) => [...collectComparisonLiteralOperands(half, bindingPropertyNames)])
    );
  }
  const normalized = normaliseRuleExpression(expression);
  try {
    const ast = parseRuleExpression(normalized);
    const literals = new Set<string>();
    collectComparisonLiteralsFromAst(ast, bindingPropertyNames, literals);
    return literals;
  } catch {
    return collectComparisonLiteralOperandsRegex(expression, bindingPropertyNames);
  }
}

/** Properties referenced in the expression but not covered by configured bindings. */
export function findMissingRuleBindings(
  expression: string,
  bindingPropertyNames: string[],
  knownProperties?: ReadonlyArray<string>
): string[] {
  const bracketed = knownProperties?.length
    ? bracketizeKnownProperties(expression, knownProperties)
    : expression;
  const bindingSet = new Set(bindingPropertyNames);
  const comparisonLiterals = collectComparisonLiteralOperands(bracketed, bindingSet);
  const expressionProperties = extractExpressionPropertyReferences(bracketed);
  const referencedProperties = expressionProperties.filter(
    (prop) =>
      !comparisonLiterals.has(prop) &&
      !RESERVED_EXPRESSION_IDENTIFIERS.has(prop) &&
      Number.isNaN(Number(prop))
  );
  return referencedProperties.filter((prop) => !bindingSet.has(prop));
}

/** Normalise legacy JS-style boolean operators and comparison operands for parsing. */
export function normaliseRuleExpression(expr: string): string {
  let normalized = expr.replace(/\s*&&\s*/g, " and ").replace(/\s*\|\|\s*/g, " or ");

  const ident = String.raw`[a-zA-Z_][a-zA-Z0-9_/]*`;
  const multiWordPattern = new RegExp(
    `(==|!=|>=|<=|>|<)\\s+((?:${ident}\\s+)+${ident})(?=\\s+(?:and\\b|or\\b|not\\b|then\\b|else\\b)|\\)|$)`,
    "g"
  );

  normalized = normalized.replace(multiWordPattern, (match, operator, literal) => {
    const trimmed = literal.trim();
    if (trimmed.includes(" ") && !trimmed.startsWith('"') && !trimmed.startsWith("'")) {
      return `${operator} "${trimmed}"`;
    }
    return match;
  });

  normalized = quoteUnquotedComparisonOperands(normalized);

  normalized = normalized.replace(/(==|!=|>=|<=|>|<)\s+(N\/A)\b/gi, '$1 "$2"');
  normalized = normalized.replace(/\b(N\/A)\s*(==|!=|>=|<=|>|<)/gi, '"$1" $2');

  return normalized;
}

function resolveIdent(name: string, context: RuleExpressionContext): unknown {
  if (Object.prototype.hasOwnProperty.call(context, name)) {
    const value = context[name];
    if (value !== undefined) return value;
  }
  return name;
}

function valuesLooselyEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  const sa = String(a).trim();
  const sb = String(b).trim();
  if (sa.toLowerCase() === sb.toLowerCase()) return true;
  const na = Number(a);
  const nb = Number(b);
  return !Number.isNaN(na) && !Number.isNaN(nb) && na === nb;
}

function compareValues(left: unknown, right: unknown, op: string): boolean {
  switch (op) {
    case "==":
      return valuesLooselyEqual(left, right);
    case "!=":
      return !valuesLooselyEqual(left, right);
    default: {
      const ln = Number(left);
      const rn = Number(right);
      const bothNumeric =
        !Number.isNaN(ln) &&
        !Number.isNaN(rn) &&
        String(left).trim() !== "" &&
        String(right).trim() !== "";
      const l = bothNumeric ? ln : left;
      const r = bothNumeric ? rn : right;
      if (op === ">") return (l as number | string) > (r as number | string);
      if (op === "<") return (l as number | string) < (r as number | string);
      if (op === ">=") return (l as number | string) >= (r as number | string);
      if (op === "<=") return (l as number | string) <= (r as number | string);
      return false;
    }
  }
}

function evaluateCall(name: string, args: unknown[]): unknown {
  switch (name) {
    case "split": {
      const [s, del = ","] = args;
      return typeof s === "string" ? s.split(String(del)) : [];
    }
    case "Num":
      return Number(args[0]);
    case "Str":
      return String(args[0]);
    default:
      throw new Error(`Unknown function in rule expression: ${name}`);
  }
}

function evaluateAst(expr: RuleExpr, context: RuleExpressionContext): unknown {
  switch (expr.kind) {
    case "literal":
      return expr.value;
    case "ident":
      return resolveIdent(expr.name, context);
    case "unary":
      return !evaluateAst(expr.expr, context);
    case "call":
      return evaluateCall(
        expr.name,
        expr.args.map((arg) => evaluateAst(arg, context))
      );
    case "binary": {
      if (expr.op === "and") {
        return (
          Boolean(evaluateAst(expr.left, context)) && Boolean(evaluateAst(expr.right, context))
        );
      }
      if (expr.op === "or") {
        return (
          Boolean(evaluateAst(expr.left, context)) || Boolean(evaluateAst(expr.right, context))
        );
      }
      const left = evaluateAst(expr.left, context);
      const right = evaluateAst(expr.right, context);
      return compareValues(left, right, expr.op);
    }
    default:
      return false;
  }
}

function buildExpressionCacheKey(expr: string, knownProperties?: ReadonlyArray<string>): string {
  if (!knownProperties?.length) return expr;
  return `${expr}::props::${knownProperties.join("\0")}`;
}

export function compileRuleExpression(
  expr: string,
  knownProperties?: ReadonlyArray<string>
): RuleExpressionEvaluator {
  const bracketed = knownProperties?.length
    ? bracketizeKnownProperties(expr, knownProperties)
    : expr;
  const normalised = normaliseRuleExpression(bracketed);
  const cacheKey = buildExpressionCacheKey(normalised, knownProperties);
  const cached = expressionCache.get(cacheKey);
  if (cached) return cached;

  const ast = parseRuleExpression(normalised);
  const evaluator: RuleExpressionEvaluator = (context) => evaluateAst(ast, context);
  expressionCache.set(cacheKey, evaluator);
  return evaluator;
}

export function evaluateRuleExpression(
  expr: string,
  context: RuleExpressionContext,
  knownProperties?: ReadonlyArray<string>
): boolean {
  try {
    return Boolean(compileRuleExpression(expr, knownProperties)(context));
  } catch {
    return false;
  }
}
