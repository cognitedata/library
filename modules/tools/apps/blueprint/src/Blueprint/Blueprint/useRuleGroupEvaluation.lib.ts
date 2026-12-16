import {
  isNavigatorInteractionPaused,
  waitWhileNavigatorInteractionPaused,
} from "@/Blueprint/Navigator/navigator-interaction-gate";
import { TOGGLE_FETCH_SUPPRESS_MS, pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type {
  BlueprintDefinition,
  PropertyBinding,
  RuleGroup,
  RuleOutput,
} from "@/Blueprint/typings";
import { pendingRuleGraphMatchesBlueprint } from "@/Blueprint/utils/blueprint-load-utils";
import {
  isFileUrlContainerShapeKey,
  resolveAssetRefForShapeKeyFromBlueprint,
  resolveExplicitRuleGroupIdsForShape,
} from "@/Blueprint/utils/relation-badge-from-cache";
import { type RelationQueryError, relationFetchDedupeKey } from "@/Blueprint/utils/relation-query";
import {
  fetchRelationReverseBatchCached,
  hydrateRelationRefsFromQueryCache,
} from "@/Blueprint/utils/relation-query-cache";
import {
  type BindingValues,
  bindingValueFor,
  bindingsReferencedInRuleExpression,
  buildRuleContext,
  normalizeRuleValue,
} from "@/Blueprint/utils/rule-context";
import { parseGroupsFromSig } from "@/Blueprint/utils/rule-eval-sig-utils";
import { ornateExportShapeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import {
  type RuleTargeting,
  buildRuleTargeting,
  ruleGroupsForShape,
  rulesForKind,
} from "@/Blueprint/utils/rule-targeting";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";
import type { ViewReference } from "@/utils/cdf";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import type { DatapointSourcesByShape } from "@/utils/cdf/data-sources/binding-values";
import { isBindingForResource, scalarBindingsOf } from "@/utils/cdf/data-sources/catalog";
import { instanceSpaceKey, resolveInstanceSpaces } from "@/utils/cdf/data-sources/instance-space";
import {
  type RuleValue,
  bindingValueKey,
  isDatapointExtractor,
  isVirtualLatestValueProperty,
} from "@/utils/cdf/data-sources/resolve-binding";
import type { ResourceKind } from "@/utils/cdf/data-sources/view-kind";
import { bindingViewRef, uniqueViews } from "@/utils/cdf/data-sources/view-ref";
import { perfSpan } from "@/utils/perf";
import type { Asset, CogniteClient, Datapoints, Timeseries } from "@cognite/sdk";
import type { QueryClient } from "@tanstack/react-query";
import type Konva from "konva";
import type { MutableRefObject } from "react";

export function shapeRuleGroupsSignature(
  shapeRuleGroups: Record<string, string[]> | undefined
): string {
  const srg = shapeRuleGroups ?? {};
  return Object.keys(srg)
    .sort()
    .map((k) => `${k}=${(srg[k] ?? []).join(",")}`)
    .join(";");
}

/** Stable key segment for rule binding definitions — busts cache when rules/bindings change. */
function bindingKeySegment(b: PropertyBinding): string {
  // The view's space and version are part of it: pointing a binding at another version or space
  // must fetch again.
  const base = `${b.property}@${b.space}:${b.view}/${b.version}/${b.extractor}${b.subExtractor ? `:${b.subExtractor}` : ""}`;
  if (b.relationType === "reverse_direct" && b.relationView && b.relationLinkProperty) {
    const filterPart = b.relationFilterCondition ? `:fc=${b.relationFilterCondition}` : "";
    return `${base}:rel=${b.relationView.space}/${b.relationView.externalId}/${b.relationView.version}:${b.relationLinkProperty}${filterPart}`;
  }
  return base;
}

export const buildRuleBindingsKey = (ruleGroups: RuleGroup[] | undefined): string =>
  (ruleGroups ?? [])
    .flatMap((g) =>
      (g.rules ?? []).map(
        (r) => `${g.id}/${r.id}:${(r.propertyBinding ?? []).map(bindingKeySegment).join("+")}`
      )
    )
    .sort()
    .join(";");

/**
 * Shape assignments for evaluation while a pending snapshot bridges Recoil lag. Per key: if the live
 * value moved since the snapshot was taken (`base`), live wins (e.g. a shape linked after a toggle);
 * otherwise the pending value wins (assignments made by the structural persist itself).
 */
export function mergePendingShapeRuleGroups(
  live: Record<string, string[]> | undefined,
  pending: Record<string, string[]> | undefined,
  base: Record<string, string[]> | undefined
): Record<string, string[]> {
  const liveSrg = live ?? {};
  const pendingSrg = pending ?? {};
  if (!base) return { ...pendingSrg, ...liveSrg };
  const same = (a: string[] | undefined, b: string[] | undefined) =>
    (a ?? []).join(",") === (b ?? []).join(",");
  const merged: Record<string, string[]> = {};
  const keys = new Set([...Object.keys(liveSrg), ...Object.keys(pendingSrg), ...Object.keys(base)]);
  for (const key of keys) {
    const value = same(liveSrg[key], base[key]) ? pendingSrg[key] : liveSrg[key];
    if (value) merged[key] = value;
  }
  return merged;
}

/**
 * Pending snapshots exist only to bridge Recoil lag in the rule graph (ruleGroups, ruleBundles,
 * enabled flags). Everything else (shapes, assignments made since) comes from the live blueprint.
 */
export function overlayPendingRuleGraph(
  recoilBlueprint: BlueprintDefinition | undefined,
  pending: BlueprintDefinition,
  baseShapeRuleGroups?: Record<string, string[]>
): BlueprintDefinition {
  if (!recoilBlueprint || recoilBlueprint === pending) return pending;
  return {
    ...recoilBlueprint,
    ruleGroups: pending.ruleGroups,
    ruleBundles: pending.ruleBundles,
    shapeRuleGroups: mergePendingShapeRuleGroups(
      recoilBlueprint.shapeRuleGroups,
      pending.shapeRuleGroups,
      baseShapeRuleGroups
    ),
  };
}

/** True once Recoil's rule graph (bindings and enabled flags) has caught up with a pending snapshot. */
export function recoilRuleGraphCaughtUp(
  recoilBlueprint: BlueprintDefinition,
  pending: BlueprintDefinition
): boolean {
  return (
    buildRuleBindingsKey(recoilBlueprint.ruleGroups) === buildRuleBindingsKey(pending.ruleGroups) &&
    computeRuleEnabledSig(recoilBlueprint.ruleGroups, recoilBlueprint.ruleBundles) ===
      computeRuleEnabledSig(pending.ruleGroups, pending.ruleBundles)
  );
}

/** Prefer pending rule graph while Recoil lags; shape data always comes from the live blueprint. */
export function resolveBlueprintRefForEval(
  recoilBlueprint: BlueprintDefinition | undefined,
  pendingStructural: BlueprintDefinition | undefined,
  pendingStructuralBaseSrg?: Record<string, string[]>
): BlueprintDefinition | undefined {
  if (pendingStructural) {
    return overlayPendingRuleGraph(recoilBlueprint, pendingStructural, pendingStructuralBaseSrg);
  }
  const pending = pendingRuleGraphSnapshotRef.current;
  if (pending && recoilBlueprint && !pendingRuleGraphMatchesBlueprint(pending, recoilBlueprint)) {
    return recoilBlueprint;
  }
  if (pending && recoilBlueprint) {
    const recoilSig = computeRuleEnabledSig(
      recoilBlueprint.ruleGroups,
      recoilBlueprint.ruleBundles
    );
    const pendingSig = computeRuleEnabledSig(pending.ruleGroups, pending.ruleBundles);
    if (recoilSig !== pendingSig) {
      return overlayPendingRuleGraph(recoilBlueprint, pending);
    }
  }
  if (pending) return overlayPendingRuleGraph(recoilBlueprint, pending);
  return recoilBlueprint;
}

/** Group IDs whose binding entries were purely additive between two binding keys. */
export function getAdditiveOnlyBindingGroupIds(
  priorKey: string | null,
  currentKey: string
): Set<string> | null {
  if (!priorKey) return null;
  const priorEntries = priorKey.split(";").filter(Boolean);
  const currentEntrySet = new Set(currentKey.split(";").filter(Boolean));
  for (const entry of priorEntries) {
    if (!currentEntrySet.has(entry)) return null;
  }
  const addedGroupIds = new Set<string>();
  for (const entry of currentEntrySet) {
    if (!priorEntries.includes(entry)) {
      addedGroupIds.add(entry.split("/")[0]);
    }
  }
  return addedGroupIds.size > 0 ? addedGroupIds : null;
}

export function shapeKeysAssignedToGroups(
  shapeRuleGroups: Record<string, string[]> | undefined,
  groupIds: Set<string>
): Set<string> {
  const keys = new Set<string>();
  for (const [shapeKey, ids] of Object.entries(shapeRuleGroups ?? {})) {
    if (ids.some((id) => groupIds.has(id))) keys.add(shapeKey);
  }
  return keys;
}

export function mergeResourcesByExternalId<T extends { externalId?: string }>(
  prior: T[],
  next: T[]
): T[] {
  const byId = new Map<string, T>();
  for (const item of prior) {
    if (item.externalId) byId.set(String(item.externalId), item);
  }
  for (const item of next) {
    if (item.externalId) byId.set(String(item.externalId), item);
  }
  return [...byId.values()];
}

export function mergeDatapointsSeries(prior: Datapoints[], next: Datapoints[]): Datapoints[] {
  const byKey = new Map<string, Datapoints>();
  const keyOf = (d: Datapoints) =>
    d.externalId != null ? String(d.externalId) : d.id != null ? String(d.id) : "";
  for (const d of prior) {
    const k = keyOf(d);
    if (k) byKey.set(k, d);
  }
  for (const d of next) {
    const k = keyOf(d);
    if (k) byKey.set(k, d);
  }
  return [...byKey.values()];
}

/** React Query key for rule-eval binding fetch — used for eager fetch before Recoil catches up. */
export const ruleEvalDmConfigKey = (
  appDmConfig: Record<string, unknown> | null | undefined
): string => JSON.stringify(appDmConfig ?? {});

/**
 * Which resource each linked shape points at. Linking, re-linking or unlinking a shape changes it,
 * so evaluation never treats a changed link as an unchanged blueprint.
 */
export function linkedResourcesSignature(ornateShapes: OrnateShapeObject[] | undefined): string {
  const parts: string[] = [];
  for (const { attrs } of flattenOrnateExport(ornateShapes)) {
    const resource = attrs?.coreAssetExternalId || attrs?.coreTimeseriesExternalId;
    if (resource && attrs?.id) parts.push(`${attrs.id}=${resource}`);
  }
  return parts.sort().join(";");
}

/** `shapeRuleGroups` signature plus the shapes' links: what a fetch's values depend on. */
export function ruleEvalSourceSignature(
  shapeRuleGroups: Record<string, string[]> | undefined,
  ornateShapes: OrnateShapeObject[] | undefined
): string {
  const srg = shapeRuleGroupsSignature(shapeRuleGroups);
  const links = linkedResourcesSignature(ornateShapes);
  return links ? `${srg}#${links}` : srg;
}

export const buildRuleEvaluationQueryKey = (
  blueprint: BlueprintDefinition | undefined,
  appDmConfig: Record<string, unknown> | null | undefined
) => {
  const srgKey = ruleEvalSourceSignature(blueprint?.shapeRuleGroups, blueprint?.ornateShapes);
  const flat = flattenOrnateExport(blueprint?.ornateShapes);
  const shapesKey = `${flat.length}:${flat
    .map((s) => String((s.attrs as { id?: string })?.id ?? ""))
    .join(",")}`;
  const ruleBindingsKey = buildRuleBindingsKey(blueprint?.ruleGroups);
  const dmKey = ruleEvalDmConfigKey(appDmConfig);
  return ["all-assets", srgKey, shapesKey, ruleBindingsKey, dmKey] as const;
};

/** Fetch-phase attribute cache hit — dm config must match (app.json load races defaults). */
/** How often rule values are fetched again while time series shapes are on the canvas. */
export const RULE_EVAL_REFRESH_MS = 5 * 60 * 1000;

export function ruleEvalFetchCacheHit(input: {
  hasCachedData: boolean;
  bindingsKeyMatch: boolean;
  srgSigMatch: boolean;
  enabledSigMatch: boolean;
  dmKeyMatch: boolean;
  /** How old the cached values are; at or past `RULE_EVAL_REFRESH_MS` they are fetched again. */
  cachedAgeMs?: number;
}): boolean {
  return (
    input.hasCachedData &&
    (input.cachedAgeMs === undefined || input.cachedAgeMs < RULE_EVAL_REFRESH_MS) &&
    input.bindingsKeyMatch &&
    input.srgSigMatch &&
    input.enabledSigMatch &&
    input.dmKeyMatch
  );
}

/** Shape ids that have a linked CDF resource (same criteria as rule-eval instance lookups). */
export function linkedShapeKeysFromBlueprint(
  blueprint: BlueprintDefinition | undefined
): Set<string> {
  const out = new Set<string>();
  for (const raw of flattenOrnateExport(blueprint?.ornateShapes)) {
    const attrs = raw.attrs as {
      id?: string;
      coreAssetExternalId?: string;
      coreTimeseriesExternalId?: string;
      coreFileExternalId?: string;
      fileReference?: { externalId?: string };
    };
    const shapeId = ornateExportShapeRuleKey(attrs, (raw as { id?: string }).id);
    if (!shapeId) continue;
    if (
      attrs.coreAssetExternalId ||
      attrs.coreTimeseriesExternalId ||
      attrs.coreFileExternalId ||
      attrs.fileReference?.externalId
    ) {
      out.add(shapeId);
    }
  }
  return out;
}

export type EvalRuleGroupContext = {
  blueprint: BlueprintDefinition | undefined;
  /** `shapeRuleGroups` with inherited annotation groups filled in (unlinked shapes' scope). */
  effectiveShapeRuleGroups: Record<string, string[]>;
  stage: Konva.Stage | undefined;
  /** Scope of every group (tags, or every resource), from `buildRuleTargeting`. */
  targeting: RuleTargeting;
  linkedRefByShapeKey:
    | ReadonlyMap<string, { externalId: string; resourceType: ResourceKind }>
    | null
    | undefined;
};

/**
 * Rule groups a pass evaluates for one shape (`ruleGroupsForShape`): by the shape's link and the
 * groups' scope when it is linked, else its own (or inherited annotation) groups. The filtered
 * (rule-toggle) pass, the relation prefetch and the evaluation all use this, so a pass never skips
 * a shape it would evaluate.
 */
export function resolveEvalRuleGroupIdsForShape(
  shapeKey: string,
  context: EvalRuleGroupContext
): string[] {
  const ref = context.linkedRefByShapeKey?.get(shapeKey);
  const explicit = ref
    ? []
    : resolveExplicitRuleGroupIdsForShape(
        context.blueprint,
        shapeKey,
        context.effectiveShapeRuleGroups,
        context.stage
      );
  return ruleGroupsForShape(
    context.targeting,
    ref ? { kind: ref.resourceType, externalId: ref.externalId } : undefined,
    explicit
  );
}

export function hasReverseRelationRules(bp: BlueprintDefinition | undefined): boolean {
  if (!bp?.ruleGroups) return false;
  for (const g of bp.ruleGroups) {
    if (!g.rules) continue;
    for (const r of g.rules) {
      if (!r.propertyBinding) continue;
      for (const b of r.propertyBinding) {
        if (b.relationType === "reverse_direct" && b.relationView && b.relationLinkProperty) {
          return true;
        }
      }
    }
  }
  return false;
}

/** A value as rules compare it (numeric text as a number, booleans as booleans); see rule-context. */
export const normalizeAttributeValue = normalizeRuleValue;

export { isDatapointExtractor, isVirtualLatestValueProperty };

/** Scalar binding property names of enabled asset rules in enabled groups (card rule fields). */
export function collectEnabledAssetScalarBindingPropertyKeys(
  ruleGroups: RuleGroup[] | undefined,
  kinds?: ReadonlyMap<string, ResourceKind | undefined>
): string[] {
  const keys = new Set<string>();
  for (const group of ruleGroups ?? []) {
    if (group.enabled === false) continue;
    for (const rule of rulesForKind(group, "asset", kinds)) {
      if (rule.enabled === false) continue;
      for (const binding of rule.propertyBinding ?? []) {
        if (binding.relationType === "reverse_direct") continue;
        const prop = binding.property?.trim();
        if (prop) keys.add(prop);
      }
    }
  }
  return Array.from(keys).sort((a, b) => a.localeCompare(b));
}

/**
 * The values the rules read for one shape, by property name, for the card's rule fields: the card
 * then shows exactly what a rule evaluated, from whichever view the rule binds to (the card's own
 * record only holds the configured Asset view). `values` is keyed by `bindingValueKey`
 * (`<view>#<property>`); when two views bind the same name, the first one with a value wins.
 */
export function ruleFieldValuesByProperty(
  values: Readonly<Record<string, RuleValue>> | undefined
): Record<string, RuleValue> {
  const out: Record<string, RuleValue> = {};
  for (const [key, value] of Object.entries(values ?? {})) {
    const hash = key.lastIndexOf("#");
    if (hash < 0) continue;
    const property = key.slice(hash + 1).trim();
    if (!property || value === null || value === undefined || value === "") continue;
    if (!(property in out)) out[property] = value;
  }
  return out;
}

/**
 * The views asset instance spaces are looked up in: the configured view, then the views scalar
 * asset rules bind to (relation bindings' views never: they hold other kinds of nodes).
 */
export function buildCandidateAssetViewReferences(
  configuredView: ViewReference | undefined,
  ruleGroups: RuleGroup[] | undefined,
  bindingViewKinds?: ReadonlyMap<string, ResourceKind | undefined>
): ViewReference[] {
  return uniqueViews([
    configuredView,
    ...scalarBindingsOf(ruleGroups)
      .filter((binding) => isBindingForResource(binding, "asset", bindingViewKinds))
      .map((binding) => bindingViewRef(binding)),
  ]);
}

/**
 * Resolves the instance space of every asset-linked shape in `linkedRefs` (in place) with the shared
 * data-source rules: the link's own space when a node with data exists there, else the first space
 * the configured view (then each rule view) holds the node in.
 */
export async function resolveLinkedAssetSpaces(
  client: CogniteClient,
  linkedRefs: Map<string, { space: string; externalId: string; resourceType: ResourceKind }>,
  views: ReadonlyArray<ViewReference>
): Promise<void> {
  const assets = [...linkedRefs.values()].filter((ref) => ref.resourceType === "asset");
  if (assets.length === 0 || views.length === 0) return;
  const resolved = await resolveInstanceSpaces(
    client,
    assets.map((ref) => ({ externalId: ref.externalId, storedSpace: ref.space })),
    views
  );
  for (const [shapeKey, ref] of linkedRefs) {
    if (ref.resourceType !== "asset") continue;
    const space = resolved.get(instanceSpaceKey(ref.externalId, ref.space));
    if (space && space !== ref.space) linkedRefs.set(shapeKey, { ...ref, space });
  }
}

/** Shape attributes that name the node a shape links to. */
export type LinkedShapeAttrs = {
  coreAssetExternalId?: unknown;
  coreAssetSpace?: unknown;
  coreTimeseriesExternalId?: unknown;
  coreTimeseriesSpace?: unknown;
  coreFileExternalId?: unknown;
  coreFileSpace?: unknown;
  fileReference?: { externalId?: unknown; space?: unknown } | null;
};

/**
 * The node a shape links to, from its attributes (time series first, then asset, then file: the
 * same order as `shapeLinkFromAttrs`). The stored asset space is the space lookup's starting point
 * (`resolveLinkedAssetSpaces`). Canvas and agent evaluation share this.
 */
export function linkedRefFromShapeAttrs(
  attrs: LinkedShapeAttrs | undefined,
  views: { assetSpace?: string; timeSeriesSpace?: string; fileSpace?: string }
): { space: string; externalId: string; resourceType: ResourceKind } | undefined {
  if (!attrs) return undefined;
  const text = (value: unknown): string => (value == null ? "" : String(value).trim());
  if (text(attrs.coreTimeseriesExternalId)) {
    return {
      externalId: text(attrs.coreTimeseriesExternalId),
      space: text(attrs.coreTimeseriesSpace) || views.timeSeriesSpace || getCdmSpace(),
      resourceType: "timeseries",
    };
  }
  if (text(attrs.coreAssetExternalId)) {
    return {
      externalId: text(attrs.coreAssetExternalId),
      space: linkedAssetInstanceSpace(text(attrs.coreAssetSpace) || undefined, views.assetSpace),
      resourceType: "asset",
    };
  }
  if (text(attrs.coreFileExternalId)) {
    return {
      externalId: text(attrs.coreFileExternalId),
      space: text(attrs.coreFileSpace) || views.fileSpace || getCdmSpace(),
      resourceType: "file",
    };
  }
  if (text(attrs.fileReference?.externalId)) {
    return {
      externalId: text(attrs.fileReference?.externalId),
      space: text(attrs.fileReference?.space) || views.fileSpace || getCdmSpace(),
      resourceType: "file",
    };
  }
  return undefined;
}

/**
 * The stored instance space of an asset link, as the space lookup's starting point. A stored space
 * equal to a view's own space is kept: the lookup keeps it when a node with data exists there and
 * otherwise treats it as a placeholder. Missing means `cdf_cdm`.
 */
export function linkedAssetInstanceSpace(
  coreAssetSpace: string | undefined,
  _viewSpace?: string | undefined
): string {
  return coreAssetSpace?.trim() || getCdmSpace();
}

export const parsePropertyBindings = (
  bindings: PropertyBinding[] | undefined,
  bindingValues: BindingValues | undefined
): Record<string, RuleValue> => {
  const out: Record<string, RuleValue> = {};
  if (!bindings?.length || !bindingValues) return out;
  for (const binding of bindings) {
    const value = normalizeRuleValue(bindingValueFor(binding, bindingValues));
    if (value !== undefined && !(binding.property in out)) out[binding.property] = value;
  }
  return out;
};

export { bindingValueFor, bindingsReferencedInRuleExpression };

/**
 * A rule's scalar values for one shape (by property name and the aliases its expression uses),
 * built by the shared `buildRuleContext`. Relation aggregates are added by the caller.
 */
export function buildParsedAttributesForRule(
  propertyBindings: PropertyBinding[],
  expression: string,
  bindingValues: BindingValues | undefined,
  knownPropertyNames?: ReadonlyArray<string>
): Record<string, RuleValue> {
  return buildRuleContext(
    { expression, propertyBinding: propertyBindings },
    bindingValues,
    knownPropertyNames
  ).context;
}

/** True when newSig contains rule group IDs that were not present in prevSig. */
export const hasNewRuleGroupsInSig = (prevSig: string, newSig: string): boolean => {
  const prevGroups = parseGroupsFromSig(prevSig);
  const newGroups = parseGroupsFromSig(newSig);
  for (const id of newGroups.keys()) {
    if (!prevGroups.has(id)) return true;
  }
  return false;
};

/** Signature of enabled flags for rule groups + bundles (toggle-only; no CDF refetch). */
export function computeRuleEnabledSig(
  ruleGroups: RuleGroup[] | undefined,
  ruleBundles: BlueprintDefinition["ruleBundles"]
): string {
  const groups = (ruleGroups ?? [])
    .map(
      (g) =>
        `${g.id}:${g.enabled !== false ? 1 : 0}:${(g.rules ?? []).map((r) => `${r.id}:${r.enabled !== false ? 1 : 0}`).join(",")}`
    )
    .join("|");
  const bundles = (ruleBundles ?? [])
    .map((b) => `${b.id}:${b.enabled !== false ? 1 : 0}`)
    .join("|");
  return `${groups}~${bundles}`;
}

export { TOGGLE_FETCH_SUPPRESS_MS };

/** Max unique linked assets for eager (load-time) relation prefetch with skipAssignmentCheck. */
export const EAGER_RELATION_PREFETCH_MAX_UNIQUE_ASSETS = 50;

export function countUniqueLinkedAssetRefs(
  shapeLinkedRef: Map<
    string,
    { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
  >
): number {
  const seen = new Set<string>();
  for (const ref of shapeLinkedRef.values()) {
    if (ref.resourceType !== "asset") continue;
    seen.add(`${ref.space}/${ref.externalId}`);
  }
  return seen.size;
}

/** True when a recent cached rule-state pass makes a fetchChanged runPass redundant. */
export function shouldSuppressFetchChangedAfterCachedPass(
  lastCachedRuleStatePassAt: number,
  now = performance.now()
): boolean {
  return (
    lastCachedRuleStatePassAt > 0 && now - lastCachedRuleStatePassAt < TOGGLE_FETCH_SUPPRESS_MS
  );
}

export async function executeRelationPrefetch(params: {
  queryClient: QueryClient;
  bp: BlueprintDefinition | undefined;
  client: CogniteClient | null;
  shapeLinkedRef: Map<
    string,
    { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
  > | null;
  ruleGroups: RuleGroup[];
  shapeRuleGroups: Record<string, string[]> | undefined;
  allPrefetchShapeKeys: Set<string>;
  /** The rule groups that apply to a shape (`resolveEvalRuleGroupIdsForShape`). */
  ruleGroupIdsForShape: (shapeKey: string) => string[];
  /**
   * When true, skip the per-shape assignment check and fetch for all linked asset shapes.
   * Used by the eager prefetch at blueprint load — rule-to-shape assignments may not exist
   * yet, but we want the cache warm before the user applies rules.
   * runPass("fetch") leaves this false so it only fetches for shapes with known assignments.
   */
  skipAssignmentCheck?: boolean;
  relationDataCacheRef: MutableRefObject<
    Map<
      string,
      {
        instances?: unknown[];
        error?: RelationQueryError;
      }
    >
  >;
  relationDataByDedupeRef: MutableRefObject<
    Map<
      string,
      {
        instances?: unknown[];
        error?: RelationQueryError;
      }
    >
  >;
  evalResultCacheRef: MutableRefObject<Map<string, { sig: string; output: RuleOutput[] }>>;
  blueprintRef: MutableRefObject<BlueprintDefinition | undefined>;
  isGroupSuppressedInPass: (rg: RuleGroup) => boolean;
  currentBlueprintId: string | undefined;
  stage?: Konva.Stage;
}): Promise<void> {
  const {
    queryClient,
    client,
    shapeLinkedRef,
    ruleGroups,
    shapeRuleGroups,
    allPrefetchShapeKeys,
    ruleGroupIdsForShape,
    relationDataCacheRef,
    relationDataByDedupeRef,
    evalResultCacheRef,
    blueprintRef,
    isGroupSuppressedInPass,
    currentBlueprintId,
    skipAssignmentCheck,
    stage,
    bp,
  } = params;

  const relationBindings = (ruleGroups || [])
    .flatMap((g) => (g.rules || []).flatMap((r) => r.propertyBinding || []))
    .filter((b) => b.relationType === "reverse_direct" && b.relationView && b.relationLinkProperty);

  if (relationBindings.length === 0 || !shapeLinkedRef || !client) {
    return;
  }

  if (isNavigatorInteractionPaused()) {
    return;
  }

  const staleBlueprint = (): boolean => {
    const currentId = blueprintRef.current?.externalId ?? blueprintRef.current?.id;
    return currentId !== currentBlueprintId;
  };

  const cacheKeysByDedupe = new Map<
    string,
    {
      linkedRef: { space: string; externalId: string };
      binding: PropertyBinding;
      cacheKeys: string[];
    }
  >();

  const shapeHasAssignedRelationRule = (shapeKey: string): boolean => {
    // The same groups the evaluation uses for the shape.
    return ruleGroupIdsForShape(shapeKey).some((gid) => {
      const g = ruleGroups.find((rg) => rg.id === gid);
      if (!g || isGroupSuppressedInPass(g)) return false;
      return (g.rules ?? []).some(
        (r) =>
          r.enabled !== false &&
          (r.propertyBinding ?? []).some(
            (b) => b.relationType === "reverse_direct" && b.relationView && b.relationLinkProperty
          )
      );
    });
  };

  // When skipAssignmentCheck is true (eager prefetch at load), iterate all shapes that may
  // carry rule assignments (including diagram annotation rects inheriting parent rules).
  const shapeKeysToCheck: Iterable<string> = skipAssignmentCheck
    ? allPrefetchShapeKeys
    : allPrefetchShapeKeys;

  for (const shapeKey of shapeKeysToCheck) {
    if (staleBlueprint()) return;
    if (isFileUrlContainerShapeKey(bp, shapeKey)) continue;
    if (!skipAssignmentCheck && !shapeHasAssignedRelationRule(shapeKey)) continue;

    let linkedRef = shapeLinkedRef.get(shapeKey);
    if (!linkedRef || linkedRef.resourceType !== "asset") {
      const assetRef = resolveAssetRefForShapeKeyFromBlueprint(
        bp,
        shapeKey,
        shapeLinkedRef,
        stage,
        shapeRuleGroups
      );
      if (!assetRef) continue;
      linkedRef = { ...assetRef, resourceType: "asset" };
    }

    for (const binding of relationBindings) {
      if (!binding.relationView || !binding.relationLinkProperty) continue;
      const cacheKey = `${shapeKey}:${binding.relationView.externalId}`;
      if (relationDataCacheRef.current.has(cacheKey)) continue;

      const dedupeKey = relationFetchDedupeKey(
        { space: linkedRef.space, externalId: linkedRef.externalId },
        binding.relationView,
        binding.relationLinkProperty
      );

      // React Query / dedupe cache hit — backfill per-shape keys without network.
      if (relationDataByDedupeRef.current.has(dedupeKey)) {
        const cached = relationDataByDedupeRef.current.get(dedupeKey)!;
        relationDataCacheRef.current.set(cacheKey, cached);
        continue;
      }
      if (
        hydrateRelationRefsFromQueryCache(
          queryClient,
          { space: linkedRef.space, externalId: linkedRef.externalId },
          binding.relationView,
          binding.relationLinkProperty,
          [cacheKey],
          relationDataCacheRef.current,
          relationDataByDedupeRef.current
        )
      ) {
        continue;
      }

      const existing = cacheKeysByDedupe.get(dedupeKey);
      if (existing) {
        existing.cacheKeys.push(cacheKey);
      } else {
        cacheKeysByDedupe.set(dedupeKey, {
          linkedRef,
          binding,
          cacheKeys: [cacheKey],
        });
      }
    }
  }

  if (cacheKeysByDedupe.size === 0) {
    return;
  }

  if (staleBlueprint()) return;

  type BatchGroupEntry = {
    linkedRef: { space: string; externalId: string };
    dedupeKey: string;
    cacheKeys: string[];
  };
  const batchGroups = new Map<string, { binding: PropertyBinding; entries: BatchGroupEntry[] }>();
  for (const [dedupeKey, { linkedRef, binding, cacheKeys }] of cacheKeysByDedupe.entries()) {
    const groupKey = `${binding.relationView!.space}/${binding.relationView!.externalId}/${binding.relationView!.version}|${binding.relationLinkProperty!}`;
    const existing = batchGroups.get(groupKey);
    if (existing) {
      existing.entries.push({ linkedRef, dedupeKey, cacheKeys });
    } else {
      batchGroups.set(groupKey, { binding, entries: [{ linkedRef, dedupeKey, cacheKeys }] });
    }
  }

  for (const [, { binding, entries }] of batchGroups.entries()) {
    if (staleBlueprint()) return;
    if (isNavigatorInteractionPaused()) {
      return;
    }
    await waitWhileNavigatorInteractionPaused();

    const batchResult = await fetchRelationReverseBatchCached(
      queryClient,
      client,
      entries.map((e) => e.linkedRef),
      binding.relationView!,
      binding.relationLinkProperty!
    );

    for (const { linkedRef, dedupeKey, cacheKeys } of entries) {
      const assetKey = `${linkedRef.space}/${linkedRef.externalId}`;
      const result = batchResult.get(assetKey) ?? { instances: [] };
      relationDataByDedupeRef.current.set(dedupeKey, result);
      for (const cacheKey of cacheKeys) {
        relationDataCacheRef.current.set(cacheKey, result);
      }
    }
  }

  if (!staleBlueprint()) {
    evalResultCacheRef.current.clear();
  }
}

/** Dispatched after visible canvas shapes are painted. RuleGroupsDrawer defers onUpdateBlueprint
 *  until this fires so the React cascade doesn't block the canvas frame (~4s saved). */
export const RULE_TOGGLE_CANVAS_VISIBLE_EVENT = "rule-toggle-canvas-visible";

export const SCHEDULE_RULE_STATE_EVAL_EVENT = "schedule-rule-state-eval";

export const RULE_EVAL_STAGE_HYDRATED_EVENT = "rule-eval-stage-hydrated";

/** What a shape is linked to on the live canvas right now; `null` means it was unlinked. */
export type ShapeLinkOverride = {
  resourceType: "asset" | "timeseries";
  externalId: string;
  space?: string;
} | null;

export type RuleEvalStageHydratedDetail = {
  /** Rule keys of the shapes that just appeared on the canvas. */
  shapeKeys?: string[];
  /**
   * Shapes whose link was just changed by the user, with the live canvas link. The blueprint the
   * hook holds can still be the pre-link one (state lags), so evaluation trusts this instead.
   */
  linkChanges?: Record<string, ShapeLinkOverride>;
  /**
   * The rule groups each linked shape holds after the link, for the shapes in `linkChanges`. The
   * blueprint prop can trail the link, so evaluation uses these until the blueprint agrees.
   */
  ruleGroupsByShape?: Record<string, string[]>;
};

/** Tell rule evaluation that shapes appeared on the canvas (annotation load, undo/redo, link). */
export function dispatchRuleEvalStageHydrated(
  shapeKeys?: string[],
  linkChanges?: Record<string, ShapeLinkOverride>,
  ruleGroupsByShape?: Record<string, string[]>
): void {
  if (typeof document === "undefined") return;
  document.dispatchEvent(
    new CustomEvent<RuleEvalStageHydratedDetail>(RULE_EVAL_STAGE_HYDRATED_EVENT, {
      detail: { shapeKeys, linkChanges, ruleGroupsByShape },
    })
  );
}

type LinkedRefEntry = {
  space: string;
  externalId: string;
  resourceType: "asset" | "timeseries" | "file";
};

/**
 * What a freshly linked shape paints from before its own fetch lands: the values already loaded
 * for another shape linked to the same asset, that shape's resolved instance, and the rule groups
 * the link assigned. Dropped once the fetch confirms (or the link is superseded).
 */
export type LinkSeed = {
  requestedAt: number;
  /** Rule groups the link assigned, until the blueprint holds them. */
  ruleGroupIds?: string[];
  bindings: Record<string, RuleValue>;
  linkedRef: LinkedRefEntry;
};

/**
 * The values (by `bindingValueKey`) a shape linked to `assetExternalId` needs to paint: the scalar
 * bindings of the asset rules of every group that applies to it. `null` when a relation binding is
 * among them; relation data is not part of a donor's values.
 */
export function requiredAssetBindingProperties(
  blueprint: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles"> | undefined,
  assetExternalId: string,
  kinds: ReadonlyMap<string, ResourceKind | undefined> | undefined
): string[] | null {
  if (!blueprint || (blueprint.ruleGroups ?? []).length === 0) return [];
  const targeting = buildRuleTargeting(blueprint, kinds);
  const ids = new Set(
    ruleGroupsForShape(targeting, { kind: "asset", externalId: assetExternalId }, [])
  );
  const keys = new Set<string>();
  for (const group of blueprint.ruleGroups ?? []) {
    if (!ids.has(group.id)) continue;
    for (const rule of rulesForKind(group, "asset", kinds)) {
      for (const binding of rule.propertyBinding ?? []) {
        if (binding.relationType === "reverse_direct") return null;
        if (binding.property?.trim()) keys.add(bindingValueKey(binding));
      }
    }
  }
  return [...keys];
}

/**
 * The values another shape linked to the same asset (same space when the link names one) already
 * has, if any. Only asset links reuse values, and only when the donor's values cover every
 * property in `requiredProperties` (`null`: cannot be covered); a partial seed would publish
 * "rule not fired" for the missing ones. A link nothing else uses needs its own fetch.
 */
export function seedBindingsFromSameResource(input: {
  shapeKey: string;
  link: ShapeLinkOverride;
  data: AttributeData | null | undefined;
  linkedRefs: ReadonlyMap<string, LinkedRefEntry> | null | undefined;
  requiredProperties: readonly string[] | null;
}): Pick<LinkSeed, "bindings" | "linkedRef"> | undefined {
  const { shapeKey, link, data, linkedRefs, requiredProperties } = input;
  if (
    link?.resourceType !== "asset" ||
    !data?.propertyBindingsByShape ||
    !linkedRefs ||
    !requiredProperties
  ) {
    return undefined;
  }
  for (const [donorKey, ref] of linkedRefs) {
    if (donorKey === shapeKey) continue;
    if (ref.resourceType !== "asset" || ref.externalId !== link.externalId) continue;
    if (link.space && ref.space !== link.space) continue;
    const bindings = data.propertyBindingsByShape[donorKey];
    if (!bindings || Object.keys(bindings).length === 0) continue;
    if (!requiredProperties.every((key) => key in bindings)) continue;
    return { bindings: { ...bindings }, linkedRef: { ...ref } };
  }
  return undefined;
}

/**
 * `data` with each seed's values for shapes the data has no values for yet. Data from a fetch that
 * started after the link (`dataUpdatedAt` not older than the request) with values for the shape
 * wins over its seed. Returns `data` itself when no seed applies.
 */
export function withLinkSeedBindings(
  data: AttributeData,
  seeds: ReadonlyMap<string, Pick<LinkSeed, "requestedAt" | "bindings">>,
  dataUpdatedAt: number
): AttributeData {
  if (seeds.size === 0) return data;
  const resolved = data.propertyBindingsByShape ?? {};
  let merged: PropertyBindingsByShape | undefined;
  for (const [key, seed] of seeds) {
    if (dataUpdatedAt >= seed.requestedAt && key in resolved) continue;
    merged ??= { ...resolved };
    merged[key] = seed.bindings;
  }
  return merged ? { ...data, propertyBindingsByShape: merged } : data;
}

/**
 * `blueprint` with each seed's rule groups on its shape, for the shapes whose blueprint entry is
 * not the seeded one yet. Returns `blueprint` itself when nothing differs.
 */
export function withLinkSeedRuleGroups<T extends Pick<BlueprintDefinition, "shapeRuleGroups">>(
  blueprint: T,
  seeds: ReadonlyMap<string, Pick<LinkSeed, "ruleGroupIds">>
): T {
  let merged: Record<string, string[]> | undefined;
  const current = blueprint.shapeRuleGroups ?? {};
  for (const [key, seed] of seeds) {
    const ids = seed.ruleGroupIds;
    if (!ids || ids.length === 0) continue;
    const held = current[key] ?? [];
    if (ids.every((id) => held.includes(id))) continue;
    merged ??= { ...current };
    merged[key] = [...new Set([...held, ...ids])];
  }
  return merged ? { ...blueprint, shapeRuleGroups: merged } : blueprint;
}

/** The link a blueprint's shape attrs say a shape has, in the override's shape. */
export function linkOverrideFromAttrs(attrs: {
  coreAssetExternalId?: unknown;
  coreAssetSpace?: unknown;
  coreTimeseriesExternalId?: unknown;
  coreTimeseriesSpace?: unknown;
}): ShapeLinkOverride {
  if (attrs.coreAssetExternalId) {
    return {
      resourceType: "asset",
      externalId: String(attrs.coreAssetExternalId),
      space: attrs.coreAssetSpace != null ? String(attrs.coreAssetSpace) : undefined,
    };
  }
  if (attrs.coreTimeseriesExternalId) {
    return {
      resourceType: "timeseries",
      externalId: String(attrs.coreTimeseriesExternalId),
      space: attrs.coreTimeseriesSpace != null ? String(attrs.coreTimeseriesSpace) : undefined,
    };
  }
  return null;
}

/**
 * Lets the links the user just changed (live canvas) win over the blueprint's shape attrs when
 * building the shapes' linked resources for a fetch. An override is dropped once the blueprint
 * agrees with it, so later edits (undo, redo, saved state) are never overruled by an old one.
 */
export function applyLinkOverrides(
  linkedRefs: Map<
    string,
    { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
  >,
  overrides: Map<string, ShapeLinkOverride>,
  ornateShapes: Parameters<typeof flattenOrnateExport>[0] | undefined,
  defaults: { assetSpace?: string; tsSpace?: string }
): void {
  if (overrides.size === 0) return;
  const inBlueprint = new Map<string, ShapeLinkOverride>();
  for (const raw of flattenOrnateExport(ornateShapes)) {
    const attrs = raw.attrs as { id?: string };
    if (attrs?.id) {
      inBlueprint.set(
        String(attrs.id),
        linkOverrideFromAttrs(raw.attrs as Parameters<typeof linkOverrideFromAttrs>[0])
      );
    }
  }
  for (const [key, link] of [...overrides]) {
    const saved = inBlueprint.get(key) ?? null;
    if (saved?.resourceType === link?.resourceType && saved?.externalId === link?.externalId) {
      overrides.delete(key);
      continue;
    }
    if (!link) {
      linkedRefs.delete(key);
    } else {
      linkedRefs.set(key, {
        externalId: link.externalId,
        // An asset's view space is never its instance space (the same rule as saved links); the
        // space lookup that follows resolves a placeholder to the node's real space.
        space:
          link.resourceType === "asset"
            ? linkedAssetInstanceSpace(link.space, defaults.assetSpace)
            : link.space || defaults.tsSpace || getCdmSpace(),
        resourceType: link.resourceType,
      });
    }
  }
}

let pendingUndoRulesSpan: { keys: Set<string>; end: () => number } | undefined;

/** Starts the `undo:rules-painted` timing for shapes that undo/redo brought back. */
export function startUndoRulesPaintSpan(shapeKeys: string[]): void {
  pendingUndoRulesSpan = { keys: new Set(shapeKeys), end: perfSpan("undo:rules-painted") };
}

/** Ends the pending `undo:rules-painted` timing once any restored shape has been painted. */
export function endUndoRulesPaintSpan(paintedKeys: Iterable<string>): void {
  const pending = pendingUndoRulesSpan;
  if (!pending) return;
  for (const key of paintedKeys) {
    if (pending.keys.has(key)) {
      pendingUndoRulesSpan = undefined;
      pending.end();
      return;
    }
  }
}

export type AttributeData = {
  assets: Asset[];
  timeseries: Timeseries[];
  datapoints: Datapoints[];
  propertyBindingsByShape?: Record<string, Record<string, RuleValue>>;
  /** Which values came from a series' latest datapoint, so a newer reading can be patched in. */
  datapointSources?: DatapointSourcesByShape;
  /**
   * Per shape, the `bindingValueKey`s the fetch asked for and could read. The safety net compares
   * this with what the enabled groups need: a value nobody asked for is fetched, whatever the cache
   * says. A key whose read failed is not listed (see `incompleteByShape`).
   */
  requestedByShape?: Record<string, string[]>;
  /** Per shape, the keys whose read failed (not "no value"); they are read again with backoff. */
  incompleteByShape?: Record<string, string[]>;
  /**
   * When the values were last fetched from CDF (ms). A patched-in reading does not move it, so
   * "has this shape's own fetch landed" is never answered by a value refresh.
   */
  fetchedAt?: number;
};

/** When `data` was last fetched, falling back to the query's update time. */
export function attributeDataFetchedAt(
  data: AttributeData | null | undefined,
  dataUpdatedAt: number
): number {
  return data?.fetchedAt ?? dataUpdatedAt;
}

type PropertyBindingsByShape = Record<string, Record<string, RuleValue>>;

/** How long a removed shape's fetched values stay available for undo. */
export const RETAINED_SHAPE_BINDINGS_TTL_MS = 10 * 60 * 1000;

/**
 * Carry the prior fetch's per-shape values over for shapes that are gone from both the blueprint
 * and the canvas (deleted), for up to `ttlMs`, so undo can colour them before the next fetch.
 * Shapes still present but no longer linked are not carried over. `retainedSince` records when
 * each key was first carried over and is updated in place.
 */
export function retainRemovedShapeBindings(input: {
  prior: PropertyBindingsByShape | undefined;
  fresh: PropertyBindingsByShape;
  presentKeys: ReadonlySet<string>;
  retainedSince: Map<string, number>;
  now: number;
  ttlMs?: number;
}): PropertyBindingsByShape {
  const { prior, fresh, presentKeys, retainedSince, now } = input;
  const ttlMs = input.ttlMs ?? RETAINED_SHAPE_BINDINGS_TTL_MS;
  const merged: PropertyBindingsByShape = { ...fresh };
  const stillRetained = new Set<string>();
  for (const [key, values] of Object.entries(prior ?? {})) {
    if (key in fresh || presentKeys.has(key)) continue;
    const since = retainedSince.get(key) ?? now;
    if (now - since >= ttlMs) continue;
    retainedSince.set(key, since);
    stillRetained.add(key);
    merged[key] = values;
  }
  for (const key of [...retainedSince.keys()]) {
    if (!stillRetained.has(key)) retainedSince.delete(key);
  }
  return merged;
}

/**
 * Hydrated shapes with rule assignments (or a link, which brings the bulk-apply groups) that the
 * last fetch has no values for and that have not been refetched for yet — newly added sheets,
 * whose boxes were not on the canvas at fetch time, and shapes that were just linked.
 */
export function unresolvedHydratedShapeKeys(
  shapeKeys: readonly string[] | undefined,
  shapeRuleGroups: Record<string, string[]> | undefined,
  data: AttributeData | null | undefined,
  alreadyRefetched: ReadonlySet<string>,
  linkedShapeKeys?: ReadonlySet<string>
): string[] {
  if (!shapeKeys?.length || !data) return [];
  const resolved = data.propertyBindingsByShape ?? {};
  return shapeKeys.filter(
    (key) =>
      ((shapeRuleGroups?.[key]?.length ?? 0) > 0 || linkedShapeKeys?.has(key) === true) &&
      !(key in resolved) &&
      !alreadyRefetched.has(key)
  );
}

/** Content signature of attribute data to detect value changes cheaply. */
export function computeAttributeDataContentSig(data: AttributeData | undefined): string {
  if (!data) return "";
  const parts: string[] = [];
  const pbs = data.propertyBindingsByShape;
  if (pbs) {
    const sortedShapeKeys = Object.keys(pbs).sort();
    for (const shapeKey of sortedShapeKeys) {
      const shapeProps = pbs[shapeKey];
      if (!shapeProps) continue;
      const sortedProps = Object.keys(shapeProps).sort();
      const propParts: string[] = [];
      for (const prop of sortedProps) {
        propParts.push(`${prop}:${shapeProps[prop]}`);
      }
      parts.push(`${shapeKey}={${propParts.join(",")}}`);
    }
  }
  if (data.datapoints && data.datapoints.length > 0) {
    for (const dp of data.datapoints) {
      const id = dp.externalId ?? dp.id;
      const first = dp.datapoints?.[0];
      const last = dp.datapoints?.[dp.datapoints.length - 1];
      parts.push(
        `dp:${id}:${dp.datapoints?.length ?? 0}:${first?.timestamp}:${first?.value}:${last?.timestamp}:${last?.value}`
      );
    }
  }
  return parts.join(";");
}

/**
 * Full passes clear the canvas for keys they did not evaluate; the merged result maps must drop
 * those keys too, or the viewport repaint (which reads them) paints the removed fills back.
 */
export function withUnevaluatedResultsCleared(
  outputs: Record<string, RuleOutput[]>,
  evaluatedKeys: Set<string>,
  previousResults: ReadonlyArray<Record<string, RuleOutput[]> | null | undefined>
): Record<string, RuleOutput[]> {
  const cleared: Record<string, RuleOutput[]> = {};
  for (const prev of previousResults) {
    if (!prev) continue;
    for (const [key, val] of Object.entries(prev)) {
      if (!evaluatedKeys.has(key) && val.length > 0) cleared[key] = [];
    }
  }
  return Object.keys(cleared).length === 0 ? outputs : { ...cleared, ...outputs };
}

/** Returns true if newData's propertyBindingsByShape has any shape key not in lastPassShapeKeys. */
export function hasNewPropertyBindingShapeKeys(
  lastPassShapeKeys: Set<string> | null | undefined,
  newData: AttributeData | undefined
): boolean {
  const pbs = newData?.propertyBindingsByShape;
  if (!pbs) return false;
  const newKeys = Object.keys(pbs);
  if (newKeys.length === 0) return false;
  if (!lastPassShapeKeys) return true;
  for (const k of newKeys) {
    if (!lastPassShapeKeys.has(k)) return true;
  }
  return false;
}

/** Delays before each retry of a fetch with failed reads; the last one repeats. */
export const INCOMPLETE_FETCH_RETRY_MS: readonly number[] = [2000, 5000, 15_000, 60_000];

/** The wait before retry number `attempt` (0-based). */
export function incompleteRetryDelayMs(attempt: number): number {
  return INCOMPLETE_FETCH_RETRY_MS[Math.min(attempt, INCOMPLETE_FETCH_RETRY_MS.length - 1)];
}

/**
 * The keys a fetch asked for per shape: the scalar bindings it was given (`isForShape` is the same
 * kind check the reader applies), less the ones whose read failed.
 */
export function requestedKeysByShape(
  bindingsByShape: ReadonlyMap<string, ReadonlyArray<PropertyBinding>>,
  isForShape: (shapeKey: string, binding: PropertyBinding) => boolean,
  incompleteByShape: Record<string, string[]> | undefined
): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const [shapeKey, bindings] of bindingsByShape) {
    const failed = new Set(incompleteByShape?.[shapeKey] ?? []);
    const keys = new Set<string>();
    for (const binding of bindings) {
      if (binding.relationType === "reverse_direct" || !binding.property?.trim()) continue;
      if (!isForShape(shapeKey, binding)) continue;
      const key = bindingValueKey(binding);
      if (!failed.has(key)) keys.add(key);
    }
    if (keys.size > 0) out[shapeKey] = [...keys];
  }
  return out;
}

/**
 * `fresh` values with the prior value kept for every key whose read failed this time, so a partial
 * read never takes away what an earlier read got.
 */
export function keepPriorForIncomplete(
  fresh: Record<string, Record<string, RuleValue>>,
  prior: Record<string, Record<string, RuleValue>> | undefined,
  incompleteByShape: Record<string, string[]> | undefined
): Record<string, Record<string, RuleValue>> {
  if (!prior || !incompleteByShape) return fresh;
  let out = fresh;
  for (const [shapeKey, keys] of Object.entries(incompleteByShape)) {
    for (const key of keys) {
      const old = prior[shapeKey]?.[key];
      if (old === undefined || fresh[shapeKey]?.[key] !== undefined) continue;
      if (out === fresh) out = { ...fresh };
      out[shapeKey] = { ...(out[shapeKey] ?? {}), [key]: old };
    }
  }
  return out;
}
