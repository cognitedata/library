import type { PropertyBinding } from "@/Blueprint/typings";
import type { ViewReference } from "@/utils/cdf/index";
import { createLogger } from "@/utils/logger";

import type { SourceViewDefinition } from "./view-definitions";
import type { ResourceKind } from "./view-kind";
import { bindingViewName, bindingViewRef, viewKey } from "./view-ref";

const log = createLogger("data-sources");

export type PropertyMatch = { name: string; how: "exact" | "case" | "approximate" };

/** A value a rule compares: text, a number or a boolean (kept as a boolean end to end). */
export type RuleValue = string | number | boolean;

const warnedApproximate = new Set<string>();

function approximateScore(requested: string, candidate: string): number {
  const lower = requested.toLowerCase();
  const cand = candidate.toLowerCase();
  if (lower.length >= 3 && cand.length >= 3 && (cand.includes(lower) || lower.includes(cand)))
    return 80;
  if (lower.length > 6 && cand.length > 6 && lower.slice(0, 6) === cand.slice(0, 6)) return 70;
  return 0;
}

/**
 * Finds the property a rule names among a view's properties.
 * Exact name first, then case-insensitive. Rules saved by older versions may name a property only
 * approximately; that still matches, but only when exactly one property is the best approximate
 * match (an ambiguous name matches nothing), and it is logged once.
 */
export function matchPropertyName(
  requested: string | undefined,
  available: ReadonlyArray<string>
): PropertyMatch | undefined {
  const name = requested?.trim() ?? "";
  if (!name) return undefined;
  if (available.includes(name)) return { name, how: "exact" };
  const lower = name.toLowerCase();
  const caseMatches = available.filter((p) => p.toLowerCase() === lower).sort();
  if (caseMatches.length > 0) return { name: caseMatches[0], how: "case" };
  let best = 0;
  let winners: string[] = [];
  for (const candidate of available) {
    const score = approximateScore(name, candidate);
    if (score === 0) continue;
    if (score > best) {
      best = score;
      winners = [candidate];
    } else if (score === best) {
      winners.push(candidate);
    }
  }
  if (winners.length !== 1) return undefined;
  const key = `${name}->${winners[0]}`;
  if (!warnedApproximate.has(key)) {
    warnedApproximate.add(key);
    log.warn(`[data-sources] Rule property "${name}" matched "${winners[0]}" only approximately`);
  }
  return { name: winners[0], how: "approximate" };
}

/** Rule UI uses `latest_value` in expressions; it is not a DMS view property. */
export function isVirtualLatestValueProperty(property: string | undefined): boolean {
  return property === "latest_value" || property === "__latest_value__";
}

export function normalizedExtractor(extractor: unknown): string {
  return String(extractor ?? "")
    .trim()
    .toUpperCase()
    .replace(/-/g, "_");
}

/** DMS / migrated rules may use odd casing or spacing on extractor text. */
export function isDatapointExtractor(extractor: unknown): boolean {
  const n = normalizedExtractor(extractor);
  return n === "CURRENT_VALUE" || n === "TIMESTAMP";
}

/** A node another node points to through a direct relation. */
export type NodeReference = { space?: string; externalId: string };

/** What a binding reads for one linked node, before any follow-up lookup. */
export type RawBindingValue =
  /** A value ready to use. */
  | { kind: "value"; value: RuleValue }
  /** The linked time series' latest datapoint (value or timestamp, per the extractor). */
  | { kind: "linkedDatapoint" }
  /** A direct relation: the referenced node's datapoint, name or metadata, per the extractor. */
  | { kind: "reference"; ref: NodeReference }
  | { kind: "missing" };

function asReference(value: unknown): NodeReference | undefined {
  if (!value || typeof value !== "object" || Array.isArray(value)) return undefined;
  const { externalId, space } = value as { externalId?: unknown; space?: unknown };
  if (typeof externalId !== "string" || !externalId) return undefined;
  return { externalId, ...(typeof space === "string" && space ? { space } : {}) };
}

/** A value a rule can compare: numbers, text and booleans as they are; blank text is missing. */
export function toRuleValue(value: unknown): RuleValue | undefined {
  if (typeof value === "number") return Number.isFinite(value) ? value : undefined;
  if (typeof value === "boolean") return value;
  if (typeof value === "string") return value.trim() === "" ? undefined : value;
  return undefined;
}

/**
 * Reads `binding` from `values` (the linked node's values in the binding's view).
 * `linkedKind` is the kind of resource the shape links to; only a time series shape reads its own
 * latest datapoint. `definedProperties` are the view's own properties: the rule's property name is
 * matched against them, not against the keys a node returned (DMS leaves out null properties, so a
 * node's keys can make a look-alike name win).
 */
export function resolveRawBindingValue(
  values: Readonly<Record<string, unknown>> | undefined,
  binding: Pick<
    PropertyBinding,
    "space" | "view" | "version" | "property" | "extractor" | "subExtractor"
  >,
  linkedKind: ResourceKind,
  bindingViewKind?: ResourceKind,
  definedProperties?: ReadonlyArray<string>
): RawBindingValue {
  // `latest_value` is never a view property; matching it by name could pick a look-alike property.
  const candidates = definedProperties ?? (values ? Object.keys(values) : []);
  const match = !isVirtualLatestValueProperty(binding.property)
    ? matchPropertyName(binding.property, candidates)
    : undefined;
  const raw = match ? values?.[match.name] : undefined;
  const isTimeseriesView =
    bindingViewKind === "timeseries" ||
    (bindingViewKind === undefined &&
      bindingViewName(binding).toLowerCase().includes("timeseries"));

  // Datapoints stand in only for a property the view doesn't define (or doesn't hold, when the
  // definition is unknown): a defined property that is null on the node stays missing.
  const notInView = definedProperties ? !match : raw == null;
  if (
    notInView &&
    (isDatapointExtractor(binding.extractor) ||
      (isVirtualLatestValueProperty(binding.property) && isTimeseriesView))
  ) {
    return linkedKind === "timeseries" ? { kind: "linkedDatapoint" } : { kind: "missing" };
  }
  if (raw == null) return { kind: "missing" };

  const ref = asReference(raw);
  if (ref) return { kind: "reference", ref };

  const extractor = normalizedExtractor(binding.extractor);
  if (extractor === "METADATA" && typeof raw === "object" && !Array.isArray(raw)) {
    // A metadata-like object: read the named field. A scalar property with METADATA (rules made
    // that way name the property itself as the field) falls through and reads the scalar.
    const fields = raw as Record<string, unknown>;
    const field = binding.subExtractor
      ? matchPropertyName(binding.subExtractor, Object.keys(fields))
      : undefined;
    const nested = field ? toRuleValue(fields[field.name]) : undefined;
    return nested === undefined ? { kind: "missing" } : { kind: "value", value: nested };
  }
  const value = toRuleValue(raw);
  return value === undefined ? { kind: "missing" } : { kind: "value", value };
}

/** What a referenced node offers a binding: latest datapoint, name and metadata. */
export type ReferencedNodeData = {
  latest?: { value: string | number; timestamp: number | string | Date };
  name?: string;
  metadata?: Readonly<Record<string, unknown>>;
};

/** Finishes a `reference` (or `linkedDatapoint`) value with the data of the node it points to. */
export function resolveReferencedValue(
  binding: Pick<PropertyBinding, "extractor" | "subExtractor">,
  data: ReferencedNodeData | undefined
): RuleValue | undefined {
  if (!data) return undefined;
  const extractor = normalizedExtractor(binding.extractor);
  if (extractor === "TIMESTAMP") {
    const ts = data.latest?.timestamp;
    if (ts == null) return undefined;
    return ts instanceof Date ? ts.getTime() : ts;
  }
  if (isDatapointExtractor(binding.extractor)) return toRuleValue(data.latest?.value);
  if (extractor === "NAME") return toRuleValue(data.name);
  if (extractor === "METADATA" && binding.subExtractor) {
    return toRuleValue(data.metadata?.[binding.subExtractor]);
  }
  // Any other extractor on a reference has no value (as before).
  return undefined;
}

/**
 * Where a binding's value is stored for a shape. Values are stored only under this view-qualified
 * key: two views may both have a property of the same name, and a rule reads only its own view.
 */
export function bindingValueKey(
  binding: Pick<PropertyBinding, "space" | "view" | "version" | "property">
): string {
  const ref = bindingViewRef(binding);
  return `${ref ? viewKey(ref) : bindingViewName(binding)}#${binding.property}`;
}

/** True for keys made by `bindingValueKey`, which are never property names. */
export function isBindingValueKey(key: string): boolean {
  return key.includes("#");
}

/**
 * What binding resolution knows about views: the definitions of the views rules bind to (and of the
 * views that extend them), and for each bound view the views that implement it, in a stable sorted
 * order (space, externalId, version). A `DataSourceCatalog` has this shape.
 */
export type BindingViewIndex = {
  definitions: ReadonlyMap<string, SourceViewDefinition>;
  implementers: ReadonlyMap<string, ReadonlyArray<SourceViewDefinition>>;
  /**
   * False when a view definition or the view list could not be read (a failed request, not a
   * missing view). The index is then partial and must not be remembered. Absent = complete.
   */
  complete?: boolean;
};

/** Stable order every reader uses to pick among views: space, externalId, version. */
export function compareViewRefs(a: ViewReference, b: ViewReference): number {
  return (
    a.space.localeCompare(b.space) ||
    a.externalId.localeCompare(b.externalId) ||
    a.version.localeCompare(b.version)
  );
}

/** A view a binding can read, and the property it matched there. */
export type BindingViewCandidate = { view: ViewReference; match: PropertyMatch };

/** True when a binding never needs a view property (it reads a series' datapoint instead). */
export function isDatapointBinding(
  binding: Pick<PropertyBinding, "property" | "extractor">
): boolean {
  return isVirtualLatestValueProperty(binding.property) || isDatapointExtractor(binding.extractor);
}

/**
 * The views a binding can read its property from.
 * - `known` is false when the bound view's definition isn't known (then the caller reads the bound
 *   view as before).
 * - If the bound view defines the property, it is the only candidate.
 * - Otherwise the views that implement the bound view and define the property, sorted. A view that
 *   doesn't implement the bound view is never a candidate, whatever it defines.
 */
export function bindingViewCandidates(
  binding: Pick<PropertyBinding, "space" | "view" | "version" | "property">,
  index: BindingViewIndex
): { known: boolean; candidates: BindingViewCandidate[] } {
  const ref = bindingViewRef(binding);
  const def = ref ? index.definitions.get(viewKey(ref)) : undefined;
  if (!ref || !def) return { known: false, candidates: [] };
  const own = matchPropertyName(
    binding.property,
    def.properties.map((p) => p.identifier)
  );
  if (own) return { known: true, candidates: [{ view: ref, match: own }] };
  const candidates: BindingViewCandidate[] = [];
  const implementers = [...(index.implementers.get(viewKey(ref)) ?? [])].sort((a, b) =>
    compareViewRefs(a.ref, b.ref)
  );
  for (const impl of implementers) {
    const match = matchPropertyName(
      binding.property,
      impl.properties.map((p) => p.identifier)
    );
    if (match) candidates.push({ view: impl.ref, match });
  }
  return { known: true, candidates };
}

/**
 * The view a binding reads for one node: the bound view when it defines the property, else the first
 * implementing view (sorted) that has a value for the node (`hasValue`), else the first one. Undefined
 * when no view defines the property.
 */
export function resolveBindingView(
  binding: Pick<PropertyBinding, "space" | "view" | "version" | "property">,
  index: BindingViewIndex,
  hasValue?: (view: ViewReference, property: string) => boolean
): BindingViewCandidate | undefined {
  const { candidates } = bindingViewCandidates(binding, index);
  if (candidates.length <= 1 || !hasValue) return candidates[0];
  return candidates.find((c) => hasValue(c.view, c.match.name)) ?? candidates[0];
}

/**
 * Re-points a binding at the one view that defines its property, when the bound view doesn't define
 * it and exactly one view implementing it does. Anything else comes back unchanged.
 */
export function canonicalBinding<T extends PropertyBinding>(
  binding: T,
  index: BindingViewIndex
): T {
  if (binding.relationType === "reverse_direct" || isDatapointBinding(binding)) return binding;
  const { known, candidates } = bindingViewCandidates(binding, index);
  const ref = bindingViewRef(binding);
  if (!known || !ref || candidates.length !== 1) return binding;
  const only = candidates[0];
  if (viewKey(only.view) === viewKey(ref)) return binding;
  return {
    ...binding,
    space: only.view.space,
    view: only.view.externalId,
    version: only.view.version,
    property: only.match.name,
  };
}

export function humanize(identifier: string): string {
  const spaced = identifier
    .replace(/[_-]+/g, " ")
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .trim();
  return spaced ? spaced.charAt(0).toUpperCase() + spaced.slice(1) : identifier;
}

/**
 * For each scalar binding of `rule` that reads nothing, a short message. A binding is fine when its
 * property is defined in the bound view or a view that extends it, or when it reads a datapoint.
 * Bindings whose view can't be read are not reported (nothing is known about them).
 */
export function bindingIssues(
  rule: { propertyBinding?: ReadonlyArray<PropertyBinding> },
  index: BindingViewIndex
): Array<{ binding: PropertyBinding; message: string }> {
  const out: Array<{ binding: PropertyBinding; message: string }> = [];
  for (const binding of rule.propertyBinding ?? []) {
    if (binding.relationType === "reverse_direct" || isDatapointBinding(binding)) continue;
    if (!binding.property?.trim()) continue;
    const { known, candidates } = bindingViewCandidates(binding, index);
    if (!known || candidates.length > 0) continue;
    const named = [...index.definitions.values()]
      .flatMap((def) => def.properties)
      .find((p) => p.identifier === binding.property && p.displayName)?.displayName;
    out.push({
      binding,
      message: `${named ?? humanize(binding.property)} isn't in ${bindingViewName(binding)} or the views that extend it`,
    });
  }
  return out;
}
