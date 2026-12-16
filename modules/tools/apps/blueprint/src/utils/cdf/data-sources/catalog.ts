import type { PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import type { ViewReference } from "@/utils/cdf/index";
import type { CogniteClient } from "@cognite/sdk";

import {
  type BindingViewIndex,
  compareViewRefs,
  isDatapointBinding,
  matchPropertyName,
} from "./resolve-binding";
import {
  type ReadReport,
  type SourceViewDefinition,
  listViewDefinitionsWithStatus,
  loadViewDefinitions,
} from "./view-definitions";
import { type ResourceKind, isViewKindCompatible } from "./view-kind";
import { bindingViewName, bindingViewRef, uniqueViews, viewKey } from "./view-ref";

/** Why a view is in the catalog. Order in the catalog follows this list. */
export type SourceViewOrigin = "configured" | "binding";

export type CatalogView = SourceViewDefinition & {
  key: string;
  origin: SourceViewOrigin;
  /** False when the view's definition couldn't be read (only the configured view is kept then). */
  defined: boolean;
};

/**
 * The views the app reads one kind of resource from, in the order every reader uses: the
 * configured view, then the views rules bind to. Rules carry their own views, so no deployment
 * setting is needed to pick them.
 */
export type DataSourceCatalog = BindingViewIndex & {
  kind: ResourceKind;
  configured: ViewReference;
  views: CatalogView[];
  /** Kind of every view a rule binds to (any kind), for deciding which shapes a binding applies to. */
  bindingViewKinds: ReadonlyMap<string, ResourceKind | undefined>;
  /** False when a definition or the view list could not be read (a failed request, not a missing view). */
  complete?: boolean;
};

export type DataSourceCatalogInput = {
  kind: ResourceKind;
  configuredView: ViewReference;
  ruleGroups?: ReadonlyArray<RuleGroup>;
};

/** Scalar (non-relation) bindings of every rule in `ruleGroups`, enabled or not. */
export function scalarBindingsOf(
  ruleGroups: ReadonlyArray<RuleGroup> | undefined
): PropertyBinding[] {
  const out: PropertyBinding[] = [];
  for (const group of ruleGroups ?? []) {
    for (const rule of group.rules ?? []) {
      for (const binding of rule.propertyBinding ?? []) {
        if (binding.relationType === "reverse_direct") continue;
        out.push(binding);
      }
    }
  }
  return out;
}

/** The views scalar rule bindings read from, in rule order, de-duplicated. */
export function bindingViewsOf(ruleGroups: ReadonlyArray<RuleGroup> | undefined): ViewReference[] {
  return uniqueViews(scalarBindingsOf(ruleGroups).map((binding) => bindingViewRef(binding)));
}

function makeCatalogView(
  def: SourceViewDefinition | undefined,
  ref: ViewReference,
  origin: SourceViewOrigin
): CatalogView {
  if (def) return { ...def, key: viewKey(ref), origin, defined: true };
  return {
    ref,
    key: viewKey(ref),
    origin,
    defined: false,
    implementsChain: [],
    kind: undefined,
    properties: [],
  };
}

/**
 * The kind of every view the rules bind to, from the views' definitions (cached per session). This
 * is the catalog's `bindingViewKinds` without the configured view; rule targeting needs only this.
 */
export async function loadRuleViewKinds(
  client: CogniteClient,
  ruleGroups: ReadonlyArray<RuleGroup> | undefined
): Promise<Map<string, ResourceKind | undefined>> {
  return (await loadRuleViewKindsWithStatus(client, ruleGroups)).kinds;
}

/** `loadRuleViewKinds` that also says whether every definition was read (`complete: false`: not). */
export async function loadRuleViewKindsWithStatus(
  client: CogniteClient,
  ruleGroups: ReadonlyArray<RuleGroup> | undefined
): Promise<{ kinds: Map<string, ResourceKind | undefined>; complete: boolean }> {
  const refs = bindingViewsOf(ruleGroups);
  const report: ReadReport = { incomplete: false };
  const defs = await loadViewDefinitions(client, refs, report);
  const byKey = new Map(defs.map((def) => [viewKey(def.ref), def.kind]));
  return {
    kinds: new Map(refs.map((ref) => [viewKey(ref), byKey.get(viewKey(ref))])),
    complete: !report.incomplete,
  };
}

/**
 * Definitions of the views `bindings` name, and (only when some binding names a property its own view
 * doesn't define) the views that implement them, through any depth of `implements`. The project's
 * view list is read once per session for that; `extraViews` (e.g. the configured view) are
 * candidates even if the list failed. Never throws.
 */
export async function loadBindingViewIndex(
  client: CogniteClient,
  bindings: ReadonlyArray<
    Pick<PropertyBinding, "space" | "view" | "version" | "property" | "extractor" | "relationType">
  >,
  extraViews: ReadonlyArray<ViewReference> = []
): Promise<BindingViewIndex> {
  const scalar = bindings.filter((binding) => binding.relationType !== "reverse_direct");
  const refs = uniqueViews(scalar.map((binding) => bindingViewRef(binding)));
  const report: ReadReport = { incomplete: false };
  const defs = await loadViewDefinitions(client, [...refs, ...extraViews], report);
  const definitions = new Map<string, SourceViewDefinition>(defs.map((d) => [viewKey(d.ref), d]));
  const implementers = new Map<string, SourceViewDefinition[]>();

  const needy = new Set<string>();
  for (const binding of scalar) {
    const ref = bindingViewRef(binding);
    const def = ref ? definitions.get(viewKey(ref)) : undefined;
    if (!ref || !def || isDatapointBinding(binding) || !binding.property?.trim()) continue;
    const defined = def.properties.map((p) => p.identifier);
    if (!matchPropertyName(binding.property, defined)) needy.add(viewKey(ref));
  }
  if (needy.size === 0) return { definitions, implementers, complete: !report.incomplete };

  const pool = new Map<string, SourceViewDefinition>();
  for (const def of defs) pool.set(viewKey(def.ref), def);
  try {
    const listed = await listViewDefinitionsWithStatus(client);
    if (!listed.complete) report.incomplete = true;
    for (const def of listed.definitions) pool.set(viewKey(def.ref), def);
  } catch {
    // The configured and bound views still count.
    report.incomplete = true;
  }
  for (const key of needy) {
    const found = [...pool.values()]
      .filter(
        (def) => viewKey(def.ref) !== key && def.implementsChain.some((v) => viewKey(v) === key)
      )
      .sort((a, b) => compareViewRefs(a.ref, b.ref));
    implementers.set(key, found);
    for (const def of found) definitions.set(viewKey(def.ref), def);
  }
  return { definitions, implementers, complete: !report.incomplete };
}

/** Builds the catalog for one resource kind. Never throws: unreadable views are left out. */
export async function buildDataSourceCatalog(
  client: CogniteClient,
  input: DataSourceCatalogInput
): Promise<DataSourceCatalog> {
  const { kind, configuredView, ruleGroups } = input;
  const configured: ViewReference = {
    space: configuredView.space,
    externalId: configuredView.externalId,
    version: configuredView.version,
  };
  const bindingRefs = bindingViewsOf(ruleGroups);

  const index = await loadBindingViewIndex(client, scalarBindingsOf(ruleGroups), [configured]);
  const defs = [...index.definitions.values()];
  const defByKey = new Map(defs.map((def) => [viewKey(def.ref), def]));

  const bindingViewKinds = new Map<string, ResourceKind | undefined>();
  for (const ref of bindingRefs)
    bindingViewKinds.set(viewKey(ref), defByKey.get(viewKey(ref))?.kind);

  const views: CatalogView[] = [
    makeCatalogView(defByKey.get(viewKey(configured)), configured, "configured"),
  ];
  const seen = new Set<string>([viewKey(configured)]);
  for (const ref of bindingRefs) {
    const key = viewKey(ref);
    const def = defByKey.get(key);
    if (seen.has(key) || !def || !isViewKindCompatible(def.kind, ref.externalId, kind)) continue;
    seen.add(key);
    views.push(makeCatalogView(def, ref, "binding"));
  }
  return {
    kind,
    configured,
    views,
    bindingViewKinds,
    definitions: index.definitions,
    implementers: index.implementers,
    complete: index.complete,
  };
}

/**
 * Whether `binding` applies to a shape linked to a resource of `resourceType`, by the view's kind in
 * `bindingViewKinds` (a loaded catalog's). Without a kind (definition unreadable, or no catalog yet)
 * it goes by the view's name. There is no session-wide fallback: the answer never depends on which
 * catalog happened to load first.
 */
export function isBindingForResource(
  binding: Pick<PropertyBinding, "space" | "view" | "version">,
  resourceType: ResourceKind,
  bindingViewKinds: ReadonlyMap<string, ResourceKind | undefined> | undefined
): boolean {
  const ref = bindingViewRef(binding);
  const kind = ref ? bindingViewKinds?.get(viewKey(ref)) : undefined;
  return isViewKindCompatible(kind, bindingViewName(binding), resourceType);
}
