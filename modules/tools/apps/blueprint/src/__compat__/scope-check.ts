import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { ruleKinds } from "@/Blueprint/utils/rule-targeting";
import { matchPropertyName } from "@/utils/cdf/data-sources/resolve-binding";
import {
  type ResourceKind,
  kindFromViewChain,
  legacyKindFromViewName,
} from "@/utils/cdf/data-sources/view-kind";
import { bindingViewRef, viewKey } from "@/utils/cdf/data-sources/view-ref";
import type { DeleteItem, SaveCapture } from "./compat-run";

/**
 * Read-only release check: what this version's scope rules and first save would change on stored
 * blueprints, so the changes can be looked at before release. Nothing here writes anywhere.
 */

/** A DMS view definition as `views/byids` returns it (only the parts the check reads). */
export type ViewDefinitionLike = {
  space: string;
  externalId: string;
  version: string;
  properties?: Record<string, unknown>;
  implements?: Array<{ space: string; externalId: string; version?: string }>;
};

export type ScopeCheck = {
  externalId: string;
  name: string;
  /** Groups the load step gave tags (scope recovered from their stored assignments). */
  repairedTags: Array<{ groupId: string; name: string; tags: string[] }>;
  /** Per group, how many shapes it applies to before and after the load step. */
  assignmentChanges: Array<{ groupId: string; name: string; before: number; after: number }>;
  /** Rules whose scalar bindings read from both asset and time series views: they run nowhere. */
  mixedRules: Array<{ groupId: string; ruleId: string; views: string[] }>;
  /** Bindings whose property only matched by an approximate name (needs view definitions). */
  fuzzyBindings: Array<{
    groupId: string;
    ruleId: string;
    view: string;
    property: string;
    matched: string;
  }>;
  /** Views whose kind by definition differs from the old name test (needs view definitions). */
  kindChanges: Array<{ view: string; byName: ResourceKind; byDefinition: ResourceKind }>;
  /** What the first save deletes, by kind of item. */
  deletes: Record<string, number>;
  deleteSamples: Record<string, string[]>;
  /** Properties the first save writes as null (cleared), by item. */
  clears: Array<{ externalId: string; properties: string[] }>;
  saveError?: string;
};

const SAMPLE_SIZE = 5;

function hasValue(value: unknown): boolean {
  if (value === null || value === undefined || value === "") return false;
  return !Array.isArray(value) || value.length > 0;
}

/**
 * Every instance's stored properties found in an export's recorded responses, by externalId
 * (all views merged). Reads like `instances.list` / `retrieve` / `query` return `properties` as
 * `{ <space>: { <view>: { ... } } }`.
 */
export function storedPropertiesFromLog(
  log: ReadonlyArray<{ result?: unknown }>
): Map<string, Record<string, unknown>> {
  const stored = new Map<string, Record<string, unknown>>();
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const item of value) visit(item);
      return;
    }
    if (!value || typeof value !== "object") return;
    const record = value as Record<string, unknown>;
    if (
      typeof record.externalId === "string" &&
      record.properties &&
      typeof record.properties === "object"
    ) {
      const merged = stored.get(record.externalId) ?? {};
      for (const views of Object.values(record.properties as Record<string, unknown>)) {
        if (!views || typeof views !== "object") continue;
        for (const props of Object.values(views as Record<string, unknown>)) {
          if (props && typeof props === "object") Object.assign(merged, props);
        }
      }
      stored.set(record.externalId, merged);
    }
    for (const child of Object.values(record)) visit(child);
  };
  for (const call of log) visit(call.result);
  return stored;
}

/** Which kind of item a deleted instance is, from the id schemes the save writes. */
export function deleteCategory(item: Pick<DeleteItem, "instanceType" | "externalId">): string {
  const id = item.externalId;
  if (item.instanceType === "edge") {
    if (id.includes("_shrg_")) return "shape→group edge";
    if (id.includes("_bndlrg_")) return "bundle member edge";
    return "other edge";
  }
  if (/_bind_\d+$/.test(id) || /_binding_/.test(id)) return "rule binding";
  if (/_output$/.test(id)) return "rule output";
  if (id.includes("_rgcfg_") || id.includes("_rbdlcfg_")) return "rule config node";
  if (id.includes("shapeconfig")) return "shape config file";
  if (id.includes("_shape_")) return "shape";
  return "other node";
}

function countAssignments(
  shapeRuleGroups: Readonly<Record<string, string[]>> | undefined
): Map<string, number> {
  const counts = new Map<string, number>();
  for (const ids of Object.values(shapeRuleGroups ?? {})) {
    for (const id of new Set(ids ?? [])) counts.set(id, (counts.get(id) ?? 0) + 1);
  }
  return counts;
}

function viewLabel(binding: PropertyBinding): string {
  const ref = bindingViewRef(binding);
  return ref ? viewKey(ref) : `${binding.space ?? "?"}:${binding.view ?? "?"}`;
}

function definitionChain(
  view: ViewDefinitionLike,
  byKey: ReadonlyMap<string, ViewDefinitionLike>
): Array<{ space: string; externalId: string }> {
  const chain: Array<{ space: string; externalId: string }> = [];
  const seen = new Set<string>();
  const visit = (v: { space: string; externalId: string; version?: string }) => {
    const id = `${v.space}:${v.externalId}`;
    if (seen.has(id)) return;
    seen.add(id);
    chain.push({ space: v.space, externalId: v.externalId });
    const def =
      (v.version ? byKey.get(`${id}/${v.version}`) : undefined) ??
      [...byKey.values()].find((d) => d.space === v.space && d.externalId === v.externalId);
    for (const parent of def?.implements ?? []) visit(parent);
  };
  visit(view);
  return chain;
}

/** The check for one blueprint, from the compat run (load, scope step, first save). */
export function checkBlueprintScope(input: {
  externalId: string;
  name: string;
  loaded: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">;
  reconciled: Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">;
  save: Pick<SaveCapture, "deletes" | "upserts" | "error">;
  viewDefinitions?: ReadonlyArray<ViewDefinitionLike>;
  /**
   * What DMS held before the save (`storedPropertiesFromLog`). With it, a `null` counts as a
   * clear only where a value was stored; without it, every `null` the save writes is listed.
   */
  stored?: ReadonlyMap<string, Readonly<Record<string, unknown>>>;
}): ScopeCheck {
  const { loaded, reconciled, save } = input;
  const groupsBefore = new Map((loaded.ruleGroups ?? []).map((g) => [g.id, g]));
  const groups: RuleGroup[] = reconciled.ruleGroups ?? [];

  const repairedTags = groups
    .filter((g) => {
      const before = groupsBefore.get(g.id)?.tags ?? [];
      return before.length === 0 && (g.tags ?? []).length > 0;
    })
    .map((g) => ({ groupId: g.id, name: g.name, tags: [...(g.tags ?? [])] }));

  const before = countAssignments(loaded.shapeRuleGroups);
  const after = countAssignments(reconciled.shapeRuleGroups);
  const assignmentChanges = groups
    .map((g) => ({
      groupId: g.id,
      name: g.name,
      before: before.get(g.id) ?? 0,
      after: after.get(g.id) ?? 0,
    }))
    .filter((change) => change.before !== change.after);

  const defsByKey = new Map(
    (input.viewDefinitions ?? []).map((d) => [`${d.space}:${d.externalId}/${d.version}`, d])
  );
  // Kinds as the compat run sees them (by name), and by definition when definitions were given.
  const kindsByDefinition = new Map<string, ResourceKind | undefined>();
  for (const [key, def] of defsByKey) {
    kindsByDefinition.set(key, kindFromViewChain(definitionChain(def, defsByKey)));
  }

  const mixedRules: ScopeCheck["mixedRules"] = [];
  const fuzzyBindings: ScopeCheck["fuzzyBindings"] = [];
  const bindingViews = new Map<string, PropertyBinding>();
  for (const group of groups) {
    for (const rule of group.rules ?? []) {
      const scalar = (rule.propertyBinding ?? []).filter(
        (b) => b.relationType !== "reverse_direct"
      );
      for (const binding of scalar) bindingViews.set(viewLabel(binding), binding);
      if (
        scalar.length > 0 &&
        ruleKinds(rule, kindsByDefinition.size > 0 ? kindsByDefinition : undefined).size === 0
      ) {
        mixedRules.push({
          groupId: group.id,
          ruleId: rule.id,
          views: [...new Set(scalar.map(viewLabel))].sort(),
        });
      }
      for (const binding of scalar) {
        const def = defsByKey.get(viewLabel(binding));
        if (!def || binding.property === "latest_value") continue;
        const match = matchPropertyName(binding.property, Object.keys(def.properties ?? {}));
        if (match && match.how !== "exact") {
          fuzzyBindings.push({
            groupId: group.id,
            ruleId: rule.id,
            view: viewLabel(binding),
            property: binding.property,
            matched: match.name,
          });
        }
      }
    }
  }

  const kindChanges: ScopeCheck["kindChanges"] = [];
  for (const [label, binding] of bindingViews) {
    if (!defsByKey.has(label)) continue;
    // A view whose chain names no CDM type keeps the name test at runtime: no change there.
    const byName = legacyKindFromViewName(binding.view);
    const byDefinition = kindsByDefinition.get(label);
    if (byDefinition && byDefinition !== byName) {
      kindChanges.push({ view: label, byName, byDefinition });
    }
  }

  const deletes: Record<string, number> = {};
  const deleteSamples: Record<string, string[]> = {};
  for (const item of save.deletes) {
    const category = deleteCategory(item);
    deletes[category] = (deletes[category] ?? 0) + 1;
    const samples = deleteSamples[category] ?? [];
    if (samples.length < SAMPLE_SIZE) samples.push(item.externalId);
    deleteSamples[category] = samples;
  }

  const clears: ScopeCheck["clears"] = [];
  for (const upsert of save.upserts) {
    const before = input.stored?.get(upsert.externalId);
    const cleared = (upsert.sources ?? []).flatMap((source) =>
      Object.entries(source.properties ?? {})
        .filter(
          ([property, value]) => value === null && (!input.stored || hasValue(before?.[property]))
        )
        .map(([property]) => property)
    );
    if (cleared.length > 0) clears.push({ externalId: upsert.externalId, properties: cleared });
  }

  return {
    externalId: input.externalId,
    name: input.name,
    repairedTags,
    assignmentChanges,
    mixedRules,
    fuzzyBindings,
    kindChanges,
    deletes,
    deleteSamples,
    clears,
    ...(save.error ? { saveError: `${save.error.name}: ${save.error.message}` } : {}),
  };
}

/** The report, one section per blueprint with anything to look at. */
export function renderScopeCheckMarkdown(
  project: string,
  checks: ReadonlyArray<ScopeCheck>,
  hasViewDefinitions: boolean
): string {
  const lines: string[] = [`# Scope and first-save check: ${project}`, ""];
  if (!hasViewDefinitions) {
    lines.push(
      "View definitions were not given (SCOPE_CHECK_VIEWS), so approximate property matches and view kind changes are not listed; kinds come from view names.",
      ""
    );
  }
  const totals = {
    repaired: checks.reduce((n, c) => n + c.repairedTags.length, 0),
    changed: checks.reduce((n, c) => n + c.assignmentChanges.length, 0),
    mixed: checks.reduce((n, c) => n + c.mixedRules.length, 0),
    fuzzy: checks.reduce((n, c) => n + c.fuzzyBindings.length, 0),
    kinds: checks.reduce((n, c) => n + c.kindChanges.length, 0),
    deletes: checks.reduce((n, c) => n + Object.values(c.deletes).reduce((a, b) => a + b, 0), 0),
    clears: checks.reduce((n, c) => n + c.clears.length, 0),
    errors: checks.filter((c) => c.saveError).length,
  };
  lines.push(
    `Blueprints: ${checks.length}. Groups tagged by repair: ${totals.repaired}. Groups whose shape count changes on load: ${totals.changed}. Mixed rules: ${totals.mixed}. Approximate matches: ${totals.fuzzy}. View kind changes: ${totals.kinds}. Items the first save deletes: ${totals.deletes}. Items with cleared properties: ${totals.clears}. Saves that failed: ${totals.errors}.`,
    ""
  );
  for (const check of checks) {
    const deleteTotal = Object.values(check.deletes).reduce((a, b) => a + b, 0);
    const empty =
      check.repairedTags.length +
        check.assignmentChanges.length +
        check.mixedRules.length +
        check.fuzzyBindings.length +
        check.kindChanges.length +
        deleteTotal +
        check.clears.length ===
        0 && !check.saveError;
    if (empty) continue;
    lines.push(`## ${check.name} (${check.externalId})`, "");
    if (check.saveError) lines.push(`- First save failed: ${check.saveError}`);
    for (const r of check.repairedTags) {
      lines.push(`- Tagged by repair: ${r.name} → ${r.tags.join(", ")}`);
    }
    for (const c of check.assignmentChanges) {
      lines.push(`- Applies to ${c.before} → ${c.after} shapes: ${c.name}`);
    }
    for (const m of check.mixedRules) {
      lines.push(
        `- Mixed rule (runs nowhere): ${m.groupId}/${m.ruleId} reads ${m.views.join(" + ")}`
      );
    }
    for (const f of check.fuzzyBindings) {
      lines.push(
        `- Approximate match: ${f.view}#${f.property} → ${f.matched} (${f.groupId}/${f.ruleId})`
      );
    }
    for (const k of check.kindChanges) {
      lines.push(
        `- View kind: ${k.view} was ${k.byName} by name, is ${k.byDefinition} by definition`
      );
    }
    for (const [category, count] of Object.entries(check.deletes).sort()) {
      lines.push(
        `- First save deletes ${count} × ${category} (e.g. ${(check.deleteSamples[category] ?? []).join(", ")})`
      );
    }
    for (const c of check.clears.slice(0, 20)) {
      lines.push(`- Cleared: ${c.externalId}: ${c.properties.join(", ")}`);
    }
    if (check.clears.length > 20)
      lines.push(`- … and ${check.clears.length - 20} more cleared items`);
    lines.push("");
  }
  return `${lines.join("\n")}\n`;
}
