import type { PropertyBinding, Rule, RuleOutput } from "@/Blueprint/typings";
import {
  bracketizeKnownProperties,
  collectComparisonLiteralOperands,
  comparisonParts,
  compileRuleExpression,
  extractExpressionPropertyReferences,
} from "@/Blueprint/utils/compileRuleExpression";
import { findMatchingPropertyName } from "@/Blueprint/utils/find-matching-property";
import { type RuleValue, bindingValueKey } from "@/utils/cdf/data-sources/resolve-binding";

/** One shape's fetched values, each under its binding's view-qualified key. */
export type BindingValues = Readonly<Record<string, RuleValue>>;

/** What a rule expression is evaluated against. */
export type RuleContext = Record<string, RuleValue>;

/** A binding's value for one shape: from its own view only. */
export function bindingValueFor(
  binding: Pick<PropertyBinding, "space" | "view" | "version" | "property">,
  values: BindingValues | undefined
): RuleValue | undefined {
  return values?.[bindingValueKey(binding)];
}

/**
 * A value as rules compare it: numeric text becomes a number, booleans stay booleans, blank text
 * and non-finite numbers are missing.
 */
export function normalizeRuleValue(value: unknown): RuleValue | undefined {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (trimmed === "") return undefined;
  const n = Number(trimmed);
  return Number.isFinite(n) ? n : value;
}

function labelKey(value: string): string {
  return value
    .replace(/([a-z])([A-Z])/g, "$1 $2")
    .toLowerCase()
    .replace(/[^a-z0-9]/g, "");
}

/** Whether an expression identifier may stand for a property name. */
function identifierMatchesProperty(identifier: string, property: string): boolean {
  if (identifier === property) return true;
  if (labelKey(identifier) === labelKey(property)) return true;
  return (
    findMatchingPropertyName(identifier, [property]) === property ||
    findMatchingPropertyName(property, [identifier]) === identifier
  );
}

/** The identifiers an expression names, with known multi-word property names bracketed first. */
function expressionReferences(expression: string, names: ReadonlyArray<string>): string[] {
  return extractExpressionPropertyReferences(bracketizeKnownProperties(expression, names));
}

/**
 * The expression identifiers that stand for one of `propertyNames` without naming it exactly
 * (older rules may spell a property differently). An identifier maps to a property only when
 * exactly one of them matches it; an ambiguous one maps to nothing.
 */
export function expressionAliases(
  expression: string,
  propertyNames: ReadonlyArray<string>
): Map<string, string> {
  const aliases = new Map<string, string>();
  const names = new Set(propertyNames);
  const literals = collectComparisonLiteralOperands(expression, names);
  for (const ref of expressionReferences(expression, propertyNames)) {
    if (names.has(ref) || literals.has(ref) || aliases.has(ref)) continue;
    const matches = propertyNames.filter((name) => identifierMatchesProperty(ref, name));
    if (matches.length === 1) aliases.set(ref, matches[0]);
  }
  return aliases;
}

/**
 * The bindings a rule's expression uses: named in it, named by a unique alias, or (relation
 * bindings) named through a context key such as `activities_count`. `knownPropertyNames` are other
 * names the expression may use (relation context keys).
 */
export function bindingsReferencedInRuleExpression(
  propertyBindings: ReadonlyArray<PropertyBinding>,
  expression: string,
  knownPropertyNames?: ReadonlyArray<string>
): PropertyBinding[] {
  const names = [
    ...new Set([...propertyBindings.map((b) => b.property), ...(knownPropertyNames ?? [])]),
  ];
  const refs = new Set(expressionReferences(expression, names));
  const aliased = new Set(expressionAliases(expression, names).values());
  return propertyBindings.filter((binding) => {
    const property = binding.property;
    if (refs.has(property) || aliased.has(property)) return true;
    if (binding.relationType !== "reverse_direct") return false;
    return [...refs, ...aliased].some((ref) => ref.startsWith(`${property}_`));
  });
}

export type BuiltRuleContext = {
  /** Values by property name, plus each alias the expression uses. */
  context: RuleContext;
  /** Scalar bindings the expression uses. */
  referenced: PropertyBinding[];
  /** Referenced scalar bindings without a value for this shape. */
  missing: PropertyBinding[];
};

/**
 * The context one rule is evaluated against for one shape, built only from that rule's own scalar
 * bindings (relation aggregates are added by the caller). Canvas, agent and exceedance checks all
 * use this, so the same values always give the same outcome.
 */
export function buildRuleContext(
  rule: Pick<Rule<RuleOutput>, "expression" | "propertyBinding">,
  values: BindingValues | undefined,
  knownPropertyNames?: ReadonlyArray<string>
): BuiltRuleContext {
  const expression = rule.expression ?? "";
  const scalar = (rule.propertyBinding ?? []).filter((b) => b.relationType !== "reverse_direct");
  const referenced = bindingsReferencedInRuleExpression(scalar, expression, knownPropertyNames);
  const context: RuleContext = {};
  const missing: PropertyBinding[] = [];
  for (const binding of referenced) {
    const value = normalizeRuleValue(bindingValueFor(binding, values));
    if (value === undefined) {
      missing.push(binding);
      continue;
    }
    if (!(binding.property in context)) context[binding.property] = value;
  }
  const names = [...new Set([...scalar.map((b) => b.property), ...(knownPropertyNames ?? [])])];
  for (const [alias, property] of expressionAliases(expression, names)) {
    if (property in context && !(alias in context)) context[alias] = context[property];
  }
  return { context, referenced, missing };
}

/**
 * Whether a rule fires on `context`. A gradient rule (`min <= x <= max`) fires when both halves
 * hold. An empty or malformed expression never fires.
 */
export function ruleFires(
  rule: Pick<Rule<RuleOutput>, "expression" | "type">,
  context: RuleContext,
  knownPropertyNames?: ReadonlyArray<string>
): boolean {
  const expression = rule.expression?.trim() ?? "";
  if (!expression) return false;
  try {
    // `min <= x <= max` (gradient rules, and any rule written that way): both halves must hold.
    const parts = comparisonParts(expression);
    if (parts.length === 2) {
      const low = compileRuleExpression(parts[0], knownPropertyNames);
      const high = compileRuleExpression(parts[1], knownPropertyNames);
      return Boolean(low(context)) && Boolean(high(context));
    }
    return Boolean(compileRuleExpression(expression, knownPropertyNames)(context));
  } catch {
    return false;
  }
}
