import type { AppSettings } from "@/Blueprint/service/app-settings.service";
import { APP_SETTINGS_VIEW_KEYS } from "@/Blueprint/service/app-settings.service";
import { enrichPropertyBindingsWithRelationMetadata } from "@/Blueprint/service/blueprint-dms-helpers";
import type { PropertyBinding, Rule, RuleGroup, RuleOutput } from "@/Blueprint/typings";

export type RuleOperator =
  | "greater than"
  | "greater than or equal to"
  | "less than"
  | "less than or equal to"
  | "equal to"
  | "not equal to"
  | "between";

const SYMBOL_TO_OPERATOR: Record<string, RuleOperator> = {
  ">": "greater than",
  ">=": "greater than or equal to",
  "<": "less than",
  "<=": "less than or equal to",
  "==": "equal to",
  "!=": "not equal to",
};

const OPERATOR_TO_SYMBOL: Record<RuleOperator, string> = {
  "greater than": ">",
  "greater than or equal to": ">=",
  "less than": "<",
  "less than or equal to": "<=",
  "equal to": "==",
  "not equal to": "!=",
  between: "==",
};

/** Format a single relation filter clause for storage in relationFilterCondition. */
export function formatRelationFilterClause(
  filterProperty: string,
  filterOperator: RuleOperator,
  filterValue: string
): string {
  const filterOpSymbol = OPERATOR_TO_SYMBOL[filterOperator];
  const numVal = Number(filterValue);
  const exprValue =
    Number.isFinite(numVal) && filterValue.trim() !== "" ? filterValue : `"${filterValue}"`;
  return `${filterProperty} ${filterOpSymbol} ${exprValue}`;
}

/** Merge two relation filter clauses using the row combinator (and/or). */
export function mergeRelationFilterConditions(
  existing: string | undefined,
  nextClause: string,
  combinator: "and" | "or"
): string {
  if (!existing) return nextClause;
  return `${existing} ${combinator} ${nextClause}`;
}

/** Split a compound relationFilterCondition into separate filter parts. */
export function splitRelationFilterConditions(condition: string): {
  combinator: "and" | "or";
  parts: Array<{ filterProperty: string; filterOperator: RuleOperator; filterValue: string }>;
} | null {
  const trimmed = condition.trim();
  if (!trimmed) return null;
  const combinator: "and" | "or" = /\s+or\s+/i.test(trimmed) ? "or" : "and";
  const sep = combinator === "and" ? /\s+and\s+/i : /\s+or\s+/i;
  const parts = trimmed
    .split(sep)
    .map((p) => parseFilterCondition(p.trim().replace(/^\(+|\)+$/g, "")))
    .filter((p): p is NonNullable<typeof p> => p != null);
  if (parts.length <= 1) return null;
  return { combinator, parts };
}

/** Expand one parsed relation condition into multiple rows when filter is compound. */
export function expandRelationConditionsFromCompoundFilter(
  rule: Rule<RuleOutput>,
  parsed: ParsedRelationCondition
): { combinator: "and" | "or"; conditions: ParsedRelationCondition[] } | null {
  const binding = primaryRelationBindingForRule(rule);
  if (!binding?.relationFilterCondition) return null;
  const split = splitRelationFilterConditions(binding.relationFilterCondition);
  if (!split) return null;
  return {
    combinator: split.combinator,
    conditions: split.parts.map((part) => ({ ...parsed, ...part })),
  };
}

export const RELATION_AGG_SUFFIX_MAP: Record<string, string> = {
  COUNT: "_count",
  ANY: "_any",
  ALL: "_all",
  NONE: "_none",
  MIN: "_min",
  MAX: "_max",
};

export type ParsedRelationCondition = {
  dataSourceKey: string;
  property: string;
  isRelationMode: true;
  relationView?: PropertyBinding["relationView"];
  relationLinkProperty?: string;
  aggregationFn: "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX";
  thresholdOperator: RuleOperator;
  thresholdValue: string;
  /** ANY/ALL: positive (`== true`) vs inverse (`== false`, complement/else branch) */
  aggregationMatch?: AggregationMatch;
  /** For ANY/ALL: the property on the related view being filtered */
  filterProperty?: string;
  /** For ANY/ALL: the operator for the filter condition */
  filterOperator?: RuleOperator;
  /** For ANY/ALL: the value for the filter condition */
  filterValue?: string;
};

export type AggregationMatch = "positive" | "inverse";

/** Parse `activities_any == false` style polarity for ANY/ALL aggregations. */
export function parseAnyAllAggregationMatch(
  expression: string,
  property: string,
  aggregationFn: "ANY" | "ALL"
): AggregationMatch {
  const suffix = aggregationFn === "ANY" ? "_any" : "_all";
  const escaped = `${property}${suffix}`.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const m = expression.trim().match(new RegExp(`^${escaped}\\s*(==|!=)\\s*(true|false|0|1)\\b`));
  if (!m) return "positive";
  const [, op, val] = m;
  const isFalse = val === "false" || val === "0";
  const isTrue = val === "true" || val === "1";
  if (op === "==" && isFalse) return "inverse";
  if (op === "!=" && isTrue) return "inverse";
  return "positive";
}

export function anyAllBooleanLiteral(match: AggregationMatch | undefined): "true" | "false" {
  return match === "inverse" ? "false" : "true";
}

function unquoteString(raw: string): string {
  let t = raw.trim();
  if ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))) {
    t = t.slice(1, -1);
  }
  return t;
}

/** Parse a condition expression like `status == "Overdue"` into its parts. */
function parseFilterCondition(
  condition: string
): { filterProperty: string; filterOperator: RuleOperator; filterValue: string } | null {
  const m = condition.trim().match(/^(\w+)\s*(===|==|>=|<=|>|<|!=)\s*(.+)$/);
  if (!m) return null;
  const rawOp = m[2] ?? "";
  const sym = rawOp === "===" ? "==" : rawOp;
  const op = SYMBOL_TO_OPERATOR[sym];
  if (!op) return null;
  return {
    filterProperty: m[1] ?? "",
    filterOperator: op,
    filterValue: unquoteString(m[3] ?? ""),
  };
}

/**
 * Rewrite filter property identifiers to match actual instance/view property casing.
 * e.g. agent emits `status == "CAN"` but DMS stores `Status`.
 */
export function rewriteFilterConditionForPropertyKeys(
  condition: string,
  propertyKeys: string[]
): string {
  const parsed = parseFilterCondition(condition);
  if (!parsed || propertyKeys.length === 0) return condition;
  const canonical = propertyKeys.find(
    (k) => k.toLowerCase() === parsed.filterProperty.toLowerCase()
  );
  if (!canonical || canonical === parsed.filterProperty) return condition;
  return formatRelationFilterClause(canonical, parsed.filterOperator, parsed.filterValue);
}

/** Resolve filterProperty to a known option id using case-insensitive match. */
export function resolveFilterPropertyOption(
  filterProperty: string | undefined,
  options: Array<{ value: string }>
): string | undefined {
  if (!filterProperty?.trim()) return undefined;
  const exact = options.find((o) => o.value === filterProperty);
  if (exact) return exact.value;
  const lower = filterProperty.toLowerCase();
  return options.find((o) => o.value.toLowerCase() === lower)?.value;
}

function bindingPointsAtRelationView(b: PropertyBinding): boolean {
  const relationViewId = b.relationView?.externalId?.toLowerCase();
  if (!relationViewId) return false;
  return (b.view ?? "").toLowerCase() === relationViewId;
}

function findDataSourceKeyForBinding(b: PropertyBinding, config: AppSettings): string {
  // AI often puts relationView on propertyBinding.view — relation property lives on Asset view.
  if (bindingPointsAtRelationView(b)) {
    const assetKey = APP_SETTINGS_VIEW_KEYS.find((key) => {
      const cfgView = (config[key]?.externalId ?? key).toLowerCase();
      return key === "Asset" || cfgView.includes("asset");
    });
    if (assetKey && config[assetKey]) return assetKey;
  }

  const exact = APP_SETTINGS_VIEW_KEYS.find((key) => {
    const v = config[key];
    if (!v) return false;
    return v.space === b.space && v.externalId === b.view && v.version === b.version;
  });
  if (exact) return exact;
  const bindView = (b.view ?? "").toLowerCase();
  const byType = APP_SETTINGS_VIEW_KEYS.find((key) => {
    const cfgView = (config[key]?.externalId ?? key).toLowerCase();
    return (
      cfgView === bindView ||
      (cfgView.includes("asset") && bindView.includes("asset")) ||
      (cfgView.includes("timeseries") && bindView.includes("timeseries")) ||
      (cfgView.includes("file") && bindView.includes("file"))
    );
  });
  return byType ?? APP_SETTINGS_VIEW_KEYS.find((key) => config[key]) ?? "Asset";
}

/**
 * Parse a saved relation rule expression (e.g. `activities_count > 2`) back into form fields.
 */
export function parseRelationRuleExpression(
  rule: Rule<RuleOutput>,
  config: AppSettings
): ParsedRelationCondition | null {
  const binding = primaryRelationBindingForRule(rule);
  if (!binding || !bindingHasRelationSemantics(binding)) return null;

  const expr = rule.expression?.trim() ?? "";
  if (!expr) return null;

  for (const [fn, suffix] of Object.entries(RELATION_AGG_SUFFIX_MAP)) {
    const contextKey = `${binding.property}${suffix}`;
    const escaped = contextKey.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const m = expr.match(new RegExp(`^${escaped}\\s*(===|==|>=|<=|>|<|!=)\\s*(\\S+)(?=\\s|$)`));
    if (!m) continue;

    const sym = m[1] === "===" ? "==" : m[1];
    const thresholdOperator = SYMBOL_TO_OPERATOR[sym];
    if (!thresholdOperator) return null;

    const compoundFilter = binding.relationFilterCondition
      ? splitRelationFilterConditions(binding.relationFilterCondition)
      : null;
    const filterParts =
      compoundFilter?.parts[0] ??
      (binding.relationFilterCondition
        ? parseFilterCondition(binding.relationFilterCondition)
        : null);

    const aggFn = fn as ParsedRelationCondition["aggregationFn"];
    const aggregationMatch =
      aggFn === "ANY" || aggFn === "ALL"
        ? parseAnyAllAggregationMatch(expr, binding.property ?? "", aggFn)
        : undefined;

    return {
      dataSourceKey: findDataSourceKeyForBinding(binding, config),
      property: binding.property,
      isRelationMode: true,
      relationView: binding.relationView,
      relationLinkProperty: binding.relationLinkProperty,
      aggregationFn: aggFn,
      thresholdOperator,
      thresholdValue: unquoteString(m[2] ?? ""),
      ...(aggregationMatch ? { aggregationMatch } : {}),
      ...(filterParts ?? {}),
    };
  }

  return null;
}

/**
 * Parse a saved relation rule expression with multiple conditions (e.g. `activities_count > 2 and workOrders_any == true`)
 * back into separate ParsedRelationCondition objects.
 */
export function parseRelationRuleExpressions(
  rule: Rule<RuleOutput>,
  config: AppSettings
): { conditions: ParsedRelationCondition[]; combinator: "and" | "or" } | null {
  const bindings =
    enrichedPropertyBindingsForRule(rule).filter((b) => bindingHasRelationSemantics(b)) || [];
  if (bindings.length === 0) return null;

  const expr = rule.expression?.trim() ?? "";
  if (!expr) return null;

  let combinator: "and" | "or" = "and";
  let parts: string[] = [];

  if (/\s+and\s+/i.test(expr) && !/\s+or\s+/i.test(expr)) {
    parts = expr
      .split(/\s+and\s+/i)
      .map((p) => p.trim())
      .filter(Boolean);
    combinator = "and";
  } else if (/\s+or\s+/i.test(expr)) {
    parts = expr
      .split(/\s+or\s+/i)
      .map((p) => p.trim())
      .filter(Boolean);
    combinator = "or";
  } else {
    parts = [expr];
  }

  const conditions: ParsedRelationCondition[] = [];

  for (const part of parts) {
    let matched = false;

    // Try each binding × each suffix combination
    for (const binding of bindings) {
      for (const [fn, suffix] of Object.entries(RELATION_AGG_SUFFIX_MAP)) {
        const contextKey = `${binding.property}${suffix}`;
        const escaped = contextKey.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
        const m = part.match(new RegExp(`^${escaped}\\s*(===|==|>=|<=|>|<|!=)\\s*(\\S+)(?=\\s|$)`));

        if (!m) continue;

        const sym = m[1] === "===" ? "==" : m[1];
        const thresholdOperator = SYMBOL_TO_OPERATOR[sym];
        if (!thresholdOperator) continue;

        const filterParts = binding.relationFilterCondition
          ? parseFilterCondition(binding.relationFilterCondition)
          : null;

        const aggFn = fn as ParsedRelationCondition["aggregationFn"];
        const aggregationMatch =
          aggFn === "ANY" || aggFn === "ALL"
            ? parseAnyAllAggregationMatch(part, binding.property ?? "", aggFn)
            : undefined;

        conditions.push({
          dataSourceKey: findDataSourceKeyForBinding(binding, config),
          property: binding.property,
          isRelationMode: true,
          relationView: binding.relationView,
          relationLinkProperty: binding.relationLinkProperty,
          aggregationFn: aggFn,
          thresholdOperator,
          thresholdValue: unquoteString(m[2] ?? ""),
          ...(aggregationMatch ? { aggregationMatch } : {}),
          ...(filterParts ?? {}),
        });

        matched = true;
        break;
      }

      if (matched) break;
    }

    // If any part did not match a relation condition, bail out and return null
    // to signal the caller to try the non-relation parsing path
    if (!matched) return null;
  }

  return conditions.length > 0 ? { conditions, combinator } : null;
}

/** Infer aggregation suffix used in a relation rule expression. */
export function inferRelationAggregationFn(
  binding: PropertyBinding,
  expression: string
): "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX" {
  for (const [fn, suffix] of Object.entries(RELATION_AGG_SUFFIX_MAP)) {
    if (expression.includes(`${binding.property}${suffix}`)) {
      return fn as "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX";
    }
  }
  return "COUNT";
}

/** Context key for a relation binding in an expression (e.g. activities_count). */
export function relationContextKeyForExpression(
  binding: PropertyBinding,
  expression: string
): string | undefined {
  if (!bindingHasRelationSemantics(binding)) return undefined;
  for (const suffix of Object.values(RELATION_AGG_SUFFIX_MAP)) {
    const key = `${binding.property}${suffix}`;
    if (expression.includes(key)) return key;
  }
  return undefined;
}

/** Property bindings with DMS relation metadata merged (relationBindingsJson). */
export function enrichedPropertyBindingsForRule(rule: Rule<RuleOutput>): PropertyBinding[] {
  return (
    enrichPropertyBindingsWithRelationMetadata(rule.propertyBinding, rule.metadata) ??
    rule.propertyBinding ??
    []
  );
}

function bindingHasResolvableRelationLink(binding: PropertyBinding): boolean {
  return Boolean(binding.relationView && binding.relationLinkProperty);
}

/** True when a property binding represents a reverse-direct relation rule. */
export function bindingHasRelationSemantics(binding: PropertyBinding): boolean {
  if (binding.relationType === "reverse_direct") return true;
  if (binding.view === "RELATION" && bindingHasResolvableRelationLink(binding)) {
    return true;
  }
  if (bindingHasResolvableRelationLink(binding)) return true;
  return false;
}

/** Relation binding with view + link property required for DMS queries. */
export function bindingHasResolvableRelationSemantics(binding: PropertyBinding): boolean {
  if (!bindingHasResolvableRelationLink(binding)) return false;
  if (binding.relationType === "reverse_direct") return true;
  if (binding.view === "RELATION") return true;
  // AI may nest relationView on propertyBinding without relationType until merge.
  if (binding.relationView && binding.relationLinkProperty) return true;
  return false;
}

type RuleRelationLegacyFields = Rule<RuleOutput> & {
  relationView?: PropertyBinding["relationView"];
  relationLinkProperty?: string;
  relationFilterCondition?: string;
};

function legacyRelationFieldsFromRule(rule: Rule<RuleOutput>): {
  relationView?: PropertyBinding["relationView"];
  relationLinkProperty?: string;
  relationFilterCondition?: string;
} {
  const legacy = rule as RuleRelationLegacyFields;
  if (legacy.relationView && legacy.relationLinkProperty) {
    return {
      relationView: legacy.relationView,
      relationLinkProperty: legacy.relationLinkProperty,
      ...(legacy.relationFilterCondition
        ? { relationFilterCondition: legacy.relationFilterCondition }
        : {}),
    };
  }
  return {};
}

function synthesizeRelationBindingFromLegacy(
  rule: Rule<RuleOutput>,
  enriched: PropertyBinding[]
): PropertyBinding | undefined {
  const legacy = legacyRelationFieldsFromRule(rule);
  if (!legacy.relationView || !legacy.relationLinkProperty) return undefined;
  const base = enriched[0] ?? rule.propertyBinding?.[0];
  if (!base) return undefined;
  return {
    ...base,
    relationType: "reverse_direct",
    relationView: legacy.relationView,
    relationLinkProperty: legacy.relationLinkProperty,
    ...(legacy.relationFilterCondition
      ? { relationFilterCondition: legacy.relationFilterCondition }
      : {}),
  };
}

/** True when a rule item carries relation metadata on bindings or top-level fields. */
export function ruleHasRelationBinding(rule: Rule<RuleOutput>): boolean {
  if (legacyRelationFieldsFromRule(rule).relationView) return true;
  if (enrichedPropertyBindingsForRule(rule).some(bindingHasResolvableRelationSemantics)) {
    return true;
  }
  return (rule.propertyBinding ?? []).some(bindingHasRelationSemantics);
}

/** True when any rule in the group is relation-based (report + disabled-group routing). */
export function isRelationRuleGroup(group: RuleGroup): boolean {
  return (group.rules ?? []).some(ruleHasRelationBinding);
}

/** Primary relation binding on a rule — matches eval / badge resolution order. */
export function primaryRelationBindingForRule(rule: Rule<RuleOutput>): PropertyBinding | undefined {
  const enriched = enrichedPropertyBindingsForRule(rule);
  const fromBinding = enriched.find(bindingHasResolvableRelationSemantics);
  if (fromBinding) return fromBinding;
  return synthesizeRelationBindingFromLegacy(rule, enriched);
}
