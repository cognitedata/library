import type { BlueprintDefinition, Rule, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { findMatchingRuleForAlertSegment } from "@/Blueprint/utils/alert-segment-utils";
import { RULE_DETAIL_FIELDS } from "@/Blueprint/utils/card-field-groups";
import { sortByListOrder } from "@/Blueprint/utils/list-order";
import {
  isAssetContextRuleGroup,
  isTsContextRuleGroup,
  resolveTsDisplayRuleGroupIds,
  shouldShowRuleForInspectorContext,
} from "@/Blueprint/utils/rule-thresholds";

/** Rule detail values keyed by rule-detail field key (`rule:basis`, ...). */
export type RuleDetailValues = Partial<Record<string, string>>;

/** Other spellings a rule's metadata may use for a detail (spreadsheet column names, casing). */
const DETAIL_KEY_ALIASES: Record<string, readonly string[]> = {
  basis: ["reason"],
  documentReference: ["reference", "document reference", "document_reference"],
};

const keyToken = (key: string) => key.toLowerCase().replace(/[^a-z0-9]/g, "");

function metadataText(metadata: Record<string, unknown> | undefined, key: string) {
  if (!metadata) return undefined;
  const wanted = new Set([key, ...(DETAIL_KEY_ALIASES[key] ?? [])].map(keyToken));
  const exact = metadata[key];
  const candidates = [
    exact,
    ...Object.entries(metadata).map(([k, v]) => (wanted.has(keyToken(k)) ? v : undefined)),
  ];
  for (const value of candidates) {
    if (typeof value === "string" && value.trim()) return value.trim();
  }
  return undefined;
}

const NUMBER = String.raw`-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?`;
const IDENT = String.raw`[A-Za-z_]\w*`;
const SINGLE_COMPARISON = new RegExp(String.raw`^(${IDENT})\s*(<=|>=|<|>)\s*(${NUMBER})$`);
const OUTSIDE_RANGE = new RegExp(
  String.raw`^(${IDENT})\s*<\s*(${NUMBER})\s*\|\|\s*\1\s*>\s*(${NUMBER})$`
);
const INSIDE_RANGE = new RegExp(
  String.raw`^(${IDENT})\s*>=\s*(${NUMBER})\s*&&\s*\1\s*<=\s*(${NUMBER})$`
);
const EQUALITY = new RegExp(String.raw`^(${IDENT})\s*(==|!=)\s*(true|false|${NUMBER})$`);
const OPPOSITE_OPERATOR: Record<string, string> = { "<": ">=", ">=": "<", ">": "<=", "<=": ">" };

/**
 * The expression that fires exactly when `expression` does not, for the shapes the spreadsheet
 * import writes (one-sided threshold, outside/inside a range) and for equality checks.
 * Undefined for anything else.
 */
function complementExpression(expression: string | undefined): string | undefined {
  const text = expression?.trim();
  if (!text) return undefined;
  const single = SINGLE_COMPARISON.exec(text);
  if (single) return `${single[1]} ${OPPOSITE_OPERATOR[single[2]!]} ${single[3]}`;
  const equality = EQUALITY.exec(text);
  if (equality) {
    const [, property, operator, operand] = equality;
    if (operator === "==" && (operand === "true" || operand === "false")) {
      return `${property} ${operator} ${operand === "true" ? "false" : "true"}`;
    }
    return `${property} ${operator === "==" ? "!=" : "=="} ${operand}`;
  }
  const outside = OUTSIDE_RANGE.exec(text);
  if (outside) return `${outside[1]} >= ${outside[2]} && ${outside[1]} <= ${outside[3]}`;
  const inside = INSIDE_RANGE.exec(text);
  if (inside) return `${inside[1]} < ${inside[2]} || ${inside[1]} > ${inside[3]}`;
  return undefined;
}

function normalizeExpression(expression: string | undefined): string | undefined {
  return expression?.trim().replace(/\s+/g, " ");
}

function isComplementOf(a: Rule<RuleOutput>, b: Rule<RuleOutput>): boolean {
  const complement = normalizeExpression(complementExpression(normalizeExpression(a.expression)));
  return complement !== undefined && complement === normalizeExpression(b.expression);
}

function areComplements(a: Rule<RuleOutput>, b: Rule<RuleOutput>): boolean {
  return isComplementOf(a, b) || isComplementOf(b, a);
}

/** The imported breach/within counterpart of `rule`, or undefined when it is missing or ambiguous. */
function findPairedRule(
  rule: Rule<RuleOutput>,
  rules: readonly Rule<RuleOutput>[]
): Rule<RuleOutput> | undefined {
  const candidates = rules.filter((other) => other !== rule && areComplements(other, rule));
  return candidates.length === 1 ? candidates[0] : undefined;
}

/** A group holding at most one imported spreadsheet row: one rule, or one breach/within pair. */
function isSingleRowGroup(rules: readonly Rule<RuleOutput>[]): boolean {
  return rules.length <= 1 || (rules.length === 2 && areComplements(rules[0]!, rules[1]!));
}

function collectDetailValues(
  sources: readonly (Record<string, unknown> | undefined)[]
): RuleDetailValues {
  const values: RuleDetailValues = {};
  for (const field of RULE_DETAIL_FIELDS) {
    for (const metadata of sources) {
      const value = metadataText(metadata, field.metadataKey);
      if (value) {
        values[field.key] = value;
        break;
      }
    }
  }
  return values;
}

/**
 * Rule details of a fired rule output. A detail the fired rule lacks comes from its paired rule:
 * rule imports store the details on the breach rule only, and the within-range rule is its exact
 * complement. Groups hold several spreadsheet rows, so rules without a pairing get no fallback
 * rather than another row's value.
 */
export function resolveRuleDetailValues(
  output: RuleOutput,
  group: RuleGroup | undefined
): RuleDetailValues {
  const firedRule = findMatchingRuleForAlertSegment(output, group);
  const rules = group?.rules ?? [];
  const fallbackRules = isSingleRowGroup(rules)
    ? rules
    : [firedRule && findPairedRule(firedRule, rules)];
  return collectDetailValues([
    output.metadata,
    firedRule?.metadata,
    ...fallbackRules.map((rule) => rule?.metadata),
  ]);
}

/** Rule details of a rule definition, whether or not it fired (same pairing fallback as above). */
export function resolveRuleDefinitionDetailValues(
  rule: Rule<RuleOutput>,
  group: RuleGroup
): RuleDetailValues {
  const rules = group.rules ?? [];
  const fallbackRules = isSingleRowGroup(rules) ? rules : [findPairedRule(rule, rules)];
  return collectDetailValues([rule.metadata, ...fallbackRules.map((other) => other?.metadata)]);
}

export type AssignedRuleDetails = {
  group: RuleGroup;
  rule: Rule<RuleOutput>;
  values: RuleDetailValues;
};

/**
 * Every enabled rule that applies to the shape (enabled rules of enabled groups assigned to it),
 * with its details. A rule that only restates its complement's details is left out.
 */
export function selectAssignedRuleDetails(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups"> | undefined,
  shapeId: string | undefined,
  context: "Asset" | "Time Series",
  timeSeriesExternalId?: string | null
): AssignedRuleDetails[] {
  if (!blueprint || !shapeId) return [];
  const groupIds =
    context === "Asset"
      ? (blueprint.shapeRuleGroups?.[shapeId] ?? [])
      : resolveTsDisplayRuleGroupIds(blueprint, shapeId, timeSeriesExternalId);
  const entries: AssignedRuleDetails[] = [];
  // In the order of the Rules tab, whatever order the groups were assigned in.
  const orderedGroupIds = sortByListOrder([...new Set(groupIds)], (id) => id, blueprint.ruleGroups);
  for (const groupId of orderedGroupIds) {
    const group = blueprint.ruleGroups?.find((g) => g.id === groupId);
    if (!group || group.enabled === false) continue;
    const inContext =
      context === "Asset" ? isAssetContextRuleGroup(group) : isTsContextRuleGroup(group);
    if (!inContext) continue;
    const included: AssignedRuleDetails[] = [];
    for (const rule of group.rules ?? []) {
      if (rule.enabled === false || !shouldShowRuleForInspectorContext(rule, context)) continue;
      const values = resolveRuleDefinitionDetailValues(rule, group);
      const restatesComplement = included.some(
        (entry) =>
          areComplements(entry.rule, rule) &&
          JSON.stringify(entry.values) === JSON.stringify(values)
      );
      if (!restatesComplement) included.push({ group, rule, values });
    }
    entries.push(...included);
  }
  return entries;
}
