import type {
  BlueprintDefinition,
  PropertyBinding,
  RuleGroup,
  RuleOutput,
} from "@/Blueprint/typings";
import {
  isAssetAnnotationTarget,
  isAssetLinkedDrawing,
  isDiagramAnnotationBox,
  isTimeseriesLinkedDrawing,
} from "@/Blueprint/utils/annotation-targets";
import { compileRuleExpression } from "@/Blueprint/utils/compileRuleExpression";
import {
  getBundleBulkApplyRuleGroupIds,
  inheritedAssetAnnotationRuleGroupIds,
  resolveAnnotationInheritanceRuleIds,
  resolveAssetTaggedRuleGroupIds,
  resolveAssignedRuleGroupIdsForEval,
} from "@/Blueprint/utils/getBulkRuleGroupIds";
import { computeRelationAggregation } from "@/Blueprint/utils/relation-aggregation";
import type { DmsInstance, RelationQueryError } from "@/Blueprint/utils/relation-query";
import { relationFetchDedupeKey } from "@/Blueprint/utils/relation-query";
import {
  RELATION_AGG_SUFFIX_MAP,
  bindingHasResolvableRelationSemantics,
  enrichedPropertyBindingsForRule,
  primaryRelationBindingForRule,
  relationContextKeyForExpression,
} from "@/Blueprint/utils/relation-rule-parse";
import {
  konvaNodeRuleKey,
  ornateExportShapeRuleKey,
  ruleEvalShapeKeyCandidates,
} from "@/Blueprint/utils/rule-shape-keys";
import { isRuleGroupEffectivelyOff } from "@/Blueprint/utils/rule-toggle-utils";
import { flattenOrnateExport } from "@/ornate";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import type Konva from "konva";

type RelationCacheEntry = {
  instances?: unknown[];
  error?: RelationQueryError;
};

type AssetRef = { space: string; externalId: string };

export type RelationOverlayOptions = {
  linkedShapeKeySet?: Set<string>;
  tsShapeKeySet?: Set<string>;
  stage?: Konva.Stage;
  shapeKeyCandidates?: string[];
  konvaAssetLinked?: boolean;
};

export type RelationOverlayResult = {
  badgeOutputs: RuleOutput[];
  fill: string | undefined;
  alertOutputs: RuleOutput[];
};

/** Lightweight signature — invalidates overlay lookup caches when assignments change. */
let _lastShapeRuleGroups: Record<string, string[]> | undefined;
let _lastShapeRuleGroupsSig = "0";

function shapeRuleGroupsCacheSignature(
  shapeRuleGroups: Record<string, string[]> | undefined
): string {
  if (shapeRuleGroups === _lastShapeRuleGroups) return _lastShapeRuleGroupsSig;
  if (!shapeRuleGroups) {
    _lastShapeRuleGroups = shapeRuleGroups;
    _lastShapeRuleGroupsSig = "0";
    return _lastShapeRuleGroupsSig;
  }
  let hash = 0;
  const keys = Object.keys(shapeRuleGroups).sort();
  for (const k of keys) {
    for (let i = 0; i < k.length; i++) hash = (Math.imul(hash, 31) + k.charCodeAt(i)) | 0;
    for (const id of shapeRuleGroups[k] ?? []) {
      for (let i = 0; i < id.length; i++) hash = (Math.imul(hash, 31) + id.charCodeAt(i)) | 0;
    }
  }
  _lastShapeRuleGroups = shapeRuleGroups;
  _lastShapeRuleGroupsSig = `${keys.length}:${hash}`;
  return _lastShapeRuleGroupsSig;
}

let _flatOrnateCache: WeakRef<object> | null = null;
let _flatOrnateResult: ReturnType<typeof flattenOrnateExport> = [];

function getFlatOrnateShapes(
  ornateShapes: BlueprintDefinition["ornateShapes"] | undefined
): ReturnType<typeof flattenOrnateExport> {
  if (!ornateShapes) return [];
  if (_flatOrnateCache?.deref() === ornateShapes) return _flatOrnateResult;
  _flatOrnateResult = flattenOrnateExport(ornateShapes);
  _flatOrnateCache = new WeakRef(ornateShapes);
  return _flatOrnateResult;
}

let drawingNodeIndexCache: {
  stage: Konva.Stage;
  shapeRuleGroupsSig: string;
  byShapeKey: Map<string, Konva.Node>;
} | null = null;

let explicitRuleGroupIdsCacheKey = "";
const explicitRuleGroupIdsCache = new Map<string, string[]>();

/** Test hook — clears module-level relation overlay lookup caches. */
export function clearRelationOverlayLookupCaches(): void {
  drawingNodeIndexCache = null;
  explicitRuleGroupIdsCacheKey = "";
  explicitRuleGroupIdsCache.clear();
  _lastShapeRuleGroups = undefined;
  _lastShapeRuleGroupsSig = "0";
  _flatOrnateCache = null;
  _flatOrnateResult = [];
}

function drawingNodeIndexForStage(
  stage: Konva.Stage,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): Map<string, Konva.Node> {
  const shapeRuleGroupsSig = shapeRuleGroupsCacheSignature(shapeRuleGroups);
  if (
    drawingNodeIndexCache?.stage === stage &&
    drawingNodeIndexCache.shapeRuleGroupsSig === shapeRuleGroupsSig
  ) {
    return drawingNodeIndexCache.byShapeKey;
  }
  const byShapeKey = new Map<string, Konva.Node>();
  for (const node of stage.find(".drawing")) {
    for (const candidate of ruleEvalShapeKeyCandidates(node, shapeRuleGroups)) {
      if (candidate && !byShapeKey.has(candidate)) byShapeKey.set(candidate, node);
    }
  }
  drawingNodeIndexCache = { stage, shapeRuleGroupsSig, byShapeKey };
  return byShapeKey;
}

/** Shape keys that have any per-shape relation cache entry (prefix before `:`). */
export function shapeKeysWithRelationCacheEntry(
  relationDataCache: Map<string, RelationCacheEntry>
): Set<string> {
  const keys = new Set<string>();
  for (const cacheKey of relationDataCache.keys()) {
    const colon = cacheKey.indexOf(":");
    if (colon > 0) keys.add(cacheKey.slice(0, colon));
  }
  return keys;
}

/** Cheap gate for cold-cache badge correctness (Bug 1) — used before badge build on full paint. */
export function isAwaitingRelationCacheForShape(
  shapeKey: string,
  shapeKeyCandidates: string[],
  shapeKeysWithCacheEntry: Set<string>,
  explicitRuleGroupIds: string[],
  linkedShapeKeySet: Set<string>
): boolean {
  const hasCacheEntry = shapeKeyCandidates.some((key) => shapeKeysWithCacheEntry.has(key));
  return !hasCacheEntry && (explicitRuleGroupIds.length > 0 || linkedShapeKeySet.has(shapeKey));
}

/** True when shapeKey refers to a FILE_URL container (not a drawable annotation rect). */
export function isFileUrlContainerShapeKey(
  blueprint: BlueprintDefinition | undefined,
  shapeKey: string
): boolean {
  if (!blueprint || !shapeKey) return false;
  for (const raw of getFlatOrnateShapes(blueprint.ornateShapes)) {
    const attrs = (raw as { attrs?: Record<string, unknown> }).attrs ?? {};
    const sid = ornateExportShapeRuleKey(attrs, (raw as { id?: string }).id);
    if (sid === shapeKey && attrs.type === "FILE_URL") return true;
  }
  return false;
}

/** Find a live `.drawing` node matching any eval key alias for shapeKey. */
export function findDrawingNodeForShapeKey(
  stage: Konva.Stage | undefined,
  shapeKey: string,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): Konva.Node | undefined {
  if (!stage || !shapeKey) return undefined;
  return drawingNodeIndexForStage(stage, shapeRuleGroups).get(shapeKey);
}

/** Resolve asset ref for a shape key from exported ornate data (walks parent FILE_URL chain). */
export function resolveAssetRefForShapeKeyFromBlueprint(
  blueprint: BlueprintDefinition | undefined,
  shapeKey: string,
  shapeLinkedRef?: Map<string, { space: string; externalId: string; resourceType: string }> | null,
  stage?: Konva.Stage,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): AssetRef | null {
  if (!blueprint) return null;
  const direct = shapeLinkedRef?.get(shapeKey);
  if (direct?.resourceType === "asset") {
    return { space: direct.space, externalId: direct.externalId };
  }

  const byShapeId = new Map<string, Record<string, unknown>>();
  for (const raw of getFlatOrnateShapes(blueprint.ornateShapes)) {
    const attrs = (raw as { attrs?: Record<string, unknown> }).attrs ?? {};
    const sid = ornateExportShapeRuleKey(attrs, (raw as { id?: string }).id);
    if (sid) byShapeId.set(sid, attrs);
  }

  const walk = (sid: string, depth: number): AssetRef | null => {
    if (depth > 8) return null;
    const attrs = byShapeId.get(sid);
    if (!attrs) return null;
    const assetExt = attrs.coreAssetExternalId;
    if (assetExt && String(assetExt).trim()) {
      return {
        space: String(attrs.coreAssetSpace || getCdmSpace()),
        externalId: String(assetExt),
      };
    }
    const parentFileId = attrs.parentFileId;
    if (parentFileId && String(parentFileId).trim()) {
      return walk(String(parentFileId), depth + 1);
    }
    return null;
  };

  const fromExport = walk(shapeKey, 0);
  if (fromExport) return fromExport;

  const node = findDrawingNodeForShapeKey(stage, shapeKey, shapeRuleGroups);
  if (node) return resolveAssetRefFromKonvaNode(node, stage);
  return null;
}

type ShapeLinkedRefEntry = {
  space: string;
  externalId: string;
  resourceType: "asset" | "timeseries" | "file";
};

/**
 * Merge live Konva `.drawing` asset links into shapeLinkedRef — annotation rects often
 * have coreAssetExternalId on stage but not in persisted ornate export (eval would miss).
 */
export function enrichShapeLinkedRefFromKonvaStage(
  stage: Konva.Stage | undefined,
  into: Map<string, ShapeLinkedRefEntry>,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): number {
  if (!stage) return 0;
  let enriched = 0;
  stage.find(".drawing").forEach((node) => {
    const attrs = node.attrs as Record<string, unknown> | undefined;
    const tsExt = attrs?.coreTimeseriesExternalId;
    if (tsExt != null && String(tsExt).trim()) return;

    const assetRef = resolveAssetRefFromKonvaNode(node, stage);
    if (!assetRef) return;
    const entry: ShapeLinkedRefEntry = { ...assetRef, resourceType: "asset" };
    const keys = new Set(ruleEvalShapeKeyCandidates(node, shapeRuleGroups));
    const shapeKey = konvaNodeRuleKey(node);
    if (shapeKey) keys.add(shapeKey);
    for (const key of keys) {
      if (!key) continue;
      const prev = into.get(key);
      if (prev?.resourceType === "timeseries") continue;
      if (
        prev?.resourceType === "asset" &&
        prev.externalId === assetRef.externalId &&
        prev.space === assetRef.space
      ) {
        continue;
      }
      into.set(key, entry);
      enriched += 1;
    }
  });
  return enriched;
}

/** Diagram-linked annotation rect on a FILE_URL page (not a canvas asset box). */
export function isDiagramAnnotationDrawingNode(node: Konva.Node): boolean {
  return isDiagramAnnotationBox(node.attrs);
}

/** Relation badge target: a diagram annotation rect or a drawing linked to an asset. */
export function isAssetAnnotationNode(node: Konva.Node): boolean {
  return isAssetAnnotationTarget(node.attrs);
}

/** Konva `.drawing` rects with a resolvable asset link — may exist only on stage, not in export. */
export function collectAssetDrawingShapeKeysFromStage(
  stage: Konva.Stage | undefined,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): string[] {
  if (!stage) return [];
  const keys = new Set<string>();
  stage.find(".drawing").forEach((node) => {
    if (!resolveAssetRefFromKonvaNode(node, stage)) return;
    for (const key of ruleEvalShapeKeyCandidates(node, shapeRuleGroups)) {
      if (key) keys.add(key);
    }
  });
  return [...keys];
}

/** Asset annotation `.drawing` shapes: diagram boxes and asset-linked drawings (relation badge targets). */
export function collectDiagramAnnotationDrawingShapeKeysFromStage(
  stage: Konva.Stage | undefined,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): string[] {
  if (!stage) return [];
  const keys = new Set<string>();
  stage.find(".drawing").forEach((node) => {
    if (!isAssetAnnotationNode(node)) return;
    if (!resolveAssetRefFromKonvaNode(node, stage)) return;
    for (const key of ruleEvalShapeKeyCandidates(node, shapeRuleGroups)) {
      if (key) keys.add(key);
    }
  });
  return [...keys];
}

/** Explicit shapeRuleGroups entry, else inherit from FILE_URL parent (runtime annotation rects). */
export function resolveExplicitRuleGroupIdsForShape(
  blueprint: BlueprintDefinition | undefined,
  shapeKey: string,
  shapeRuleGroups: Record<string, string[]> | undefined,
  stage?: Konva.Stage
): string[] {
  if (!blueprint) {
    return shapeRuleGroups?.[shapeKey] ?? [];
  }

  // A linked shape's entry is kept equal to what its scope gives it (`useRuleScopeMaintenance`),
  // for time series shapes too: it is used as it is.
  const direct = shapeRuleGroups?.[shapeKey] ?? [];
  if (direct.length) return direct;

  const blueprintId = blueprint.externalId ?? blueprint.id ?? "";
  const cacheKey = `${blueprintId}:${shapeRuleGroupsCacheSignature(shapeRuleGroups)}`;
  if (cacheKey !== explicitRuleGroupIdsCacheKey) {
    explicitRuleGroupIdsCacheKey = cacheKey;
    explicitRuleGroupIdsCache.clear();
  }
  const cached = explicitRuleGroupIdsCache.get(shapeKey);
  if (cached) return cached;

  const node = findDrawingNodeForShapeKey(stage, shapeKey, shapeRuleGroups);
  if (node) {
    // onAnnotationsLoad keys shapeRuleGroups by Konva node.id(); eval keys may use attrs.id.
    for (const candidateKey of ruleEvalShapeKeyCandidates(node, shapeRuleGroups)) {
      const candidateIds = shapeRuleGroups?.[candidateKey];
      if (candidateIds?.length) {
        explicitRuleGroupIdsCache.set(shapeKey, candidateIds);
        return candidateIds;
      }
    }
    const parentFileId = node.getAttr("parentFileId");
    if (parentFileId != null && String(parentFileId).trim()) {
      const tsExt = node.getAttr("coreTimeseriesExternalId");
      if (tsExt != null && String(tsExt).trim()) {
        const tagMatched = resolveAssetTaggedRuleGroupIds(blueprint, String(tsExt));
        explicitRuleGroupIdsCache.set(shapeKey, tagMatched);
        return tagMatched;
      }
      const inherited = resolveAnnotationInheritanceRuleIds(blueprint, String(parentFileId));
      explicitRuleGroupIdsCache.set(shapeKey, inherited);
      return inherited;
    }
    if (isAssetLinkedDrawing(node.attrs)) {
      const inherited = inheritedAssetAnnotationRuleGroupIds(blueprint, node.attrs);
      explicitRuleGroupIdsCache.set(shapeKey, inherited);
      return inherited;
    }
    // A pasted drawing linked to a time series has no entry yet: it gets what linking gave it.
    if (isTimeseriesLinkedDrawing(node.attrs)) {
      const tagged = resolveAssetTaggedRuleGroupIds(
        blueprint,
        String(node.attrs.coreTimeseriesExternalId)
      );
      explicitRuleGroupIdsCache.set(shapeKey, tagged);
      return tagged;
    }
  }

  for (const raw of getFlatOrnateShapes(blueprint.ornateShapes)) {
    const attrs = (raw as { attrs?: Record<string, unknown> }).attrs ?? {};
    const sid = ornateExportShapeRuleKey(attrs, (raw as { id?: string }).id);
    if (sid !== shapeKey) continue;
    const pf = attrs.parentFileId;
    if (pf != null && String(pf).trim()) {
      const tsExt = attrs.coreTimeseriesExternalId;
      if (tsExt != null && String(tsExt).trim()) {
        const tagMatched = resolveAssetTaggedRuleGroupIds(blueprint, String(tsExt));
        explicitRuleGroupIdsCache.set(shapeKey, tagMatched);
        return tagMatched;
      }
      const inherited = resolveAnnotationInheritanceRuleIds(blueprint, String(pf));
      explicitRuleGroupIdsCache.set(shapeKey, inherited);
      return inherited;
    }
    if (isAssetLinkedDrawing(attrs)) {
      const inherited = inheritedAssetAnnotationRuleGroupIds(blueprint, attrs);
      explicitRuleGroupIdsCache.set(shapeKey, inherited);
      return inherited;
    }
    if (isTimeseriesLinkedDrawing(attrs)) {
      const tagged = resolveAssetTaggedRuleGroupIds(
        blueprint,
        String(attrs.coreTimeseriesExternalId)
      );
      explicitRuleGroupIdsCache.set(shapeKey, tagged);
      return tagged;
    }
    break;
  }
  explicitRuleGroupIdsCache.set(shapeKey, []);
  return [];
}

/** Resolve asset ref from a live Konva node (direct attrs or parent FILE_URL on stage). */
export function resolveAssetRefFromKonvaNode(
  node: Konva.Node,
  stage: Konva.Stage | undefined
): AssetRef | null {
  const attrs = node.attrs as Record<string, unknown> | undefined;
  const assetExt = attrs?.coreAssetExternalId;
  if (assetExt && String(assetExt).trim()) {
    return {
      space: String(attrs?.coreAssetSpace || getCdmSpace()),
      externalId: String(assetExt),
    };
  }
  const parentFileId = attrs?.parentFileId;
  if (!parentFileId || !stage) return null;
  const parent = stage.findOne(`#${String(parentFileId)}`);
  if (!parent) return null;
  return resolveAssetRefFromKonvaNode(parent, stage);
}

function lookupRelationCacheEntry(
  shapeKey: string,
  binding: PropertyBinding,
  assetRef: AssetRef,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>
): RelationCacheEntry | undefined {
  if (!binding.relationView) return undefined;
  const cacheKey = `${shapeKey}:${binding.relationView.externalId}`;
  const direct = relationDataCache.get(cacheKey);
  if (direct) return direct;
  if (!binding.relationLinkProperty) return undefined;
  const dedupeKey = relationFetchDedupeKey(
    assetRef,
    binding.relationView,
    binding.relationLinkProperty
  );
  return relationDataByDedupe.get(dedupeKey);
}

/** Try per-shape cache keys (attrs.id vs Konva id) then asset dedupe fallback. */
export function lookupRelationCacheEntryForCandidates(
  shapeKeys: string[],
  binding: PropertyBinding,
  assetRef: AssetRef,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>
): RelationCacheEntry | undefined {
  for (const shapeKey of shapeKeys) {
    const hit = lookupRelationCacheEntry(
      shapeKey,
      binding,
      assetRef,
      relationDataCache,
      relationDataByDedupe
    );
    if (hit) return hit;
  }
  return undefined;
}

/** Rule groups assigned to a shape for relation eval / overlay fill (explicit + bulk + inheritance). */
export function resolveRelationAssignedGroupIdsForShape(
  shapeKey: string,
  blueprint: BlueprintDefinition | undefined,
  options?: {
    linkedShapeKeySet?: Set<string>;
    tsShapeKeySet?: Set<string>;
    stage?: Konva.Stage;
    /** Konva badge targets with a resolved asset ref — participate in bulk-apply like export-linked shapes. */
    konvaAssetLinked?: boolean;
  }
): string[] {
  if (!blueprint) return [];
  const explicit = resolveExplicitRuleGroupIdsForShape(
    blueprint,
    shapeKey,
    blueprint.shapeRuleGroups,
    options?.stage
  );
  const bulkIds = getBundleBulkApplyRuleGroupIds(blueprint);
  const appliesBulk =
    options?.konvaAssetLinked || (options?.linkedShapeKeySet?.has(shapeKey) ?? false);
  if (!appliesBulk) return explicit;
  return resolveAssignedRuleGroupIdsForEval(explicit, bulkIds, {
    isTimeseriesShape: options?.tsShapeKeySet?.has(shapeKey) ?? false,
  });
}

/** Resolve relation query result for rule eval — uses asset ref from blueprint when shapeLinkedRef misses. */
export function resolveRelationEvalResult(
  shapeKey: string,
  binding: PropertyBinding,
  blueprint: BlueprintDefinition | undefined,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>,
  shapeLinkedRef?: Map<string, { space: string; externalId: string; resourceType: string }> | null,
  stage?: Konva.Stage,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): RelationCacheEntry | undefined {
  if (
    binding.relationType !== "reverse_direct" ||
    !binding.relationView ||
    !binding.relationLinkProperty
  ) {
    return undefined;
  }
  const assetRef = resolveAssetRefForShapeKeyFromBlueprint(
    blueprint,
    shapeKey,
    shapeLinkedRef,
    stage,
    shapeRuleGroups
  );
  if (!assetRef) return undefined;
  const result = lookupRelationCacheEntry(
    shapeKey,
    binding,
    assetRef,
    relationDataCache,
    relationDataByDedupe
  );
  // Backfill per-shape cache so later rules on the same shape hit without dedupe walk.
  if (result) {
    const cacheKey = `${shapeKey}:${binding.relationView.externalId}`;
    if (!relationDataCache.has(cacheKey)) {
      relationDataCache.set(cacheKey, result);
    }
  }
  return result;
}

function relationBindingDedupeKey(binding: PropertyBinding): string {
  return `${binding.relationView?.externalId ?? ""}|${binding.relationLinkProperty ?? ""}`;
}

/** Filtered instance count for badge display — always via COUNT, not native agg value (ANY/ALL/NONE are booleans). */
function relationFilteredInstanceCount(instances: DmsInstance[], binding: PropertyBinding): number {
  try {
    const agg = computeRelationAggregation(
      instances,
      {
        function: "COUNT",
        ...(binding.relationFilterCondition ? { condition: binding.relationFilterCondition } : {}),
      },
      binding.property
    );
    const count = agg.values[`${binding.property}_count`];
    if (typeof count === "number" && Number.isFinite(count)) {
      return count;
    }
  } catch {
    // fall through to total
  }
  return instances.length;
}

function relationRulesByBindingInGroup(
  group: RuleGroup
): Map<string, Array<{ rule: NonNullable<RuleGroup["rules"]>[number]; binding: PropertyBinding }>> {
  const byBinding = new Map<
    string,
    Array<{ rule: NonNullable<RuleGroup["rules"]>[number]; binding: PropertyBinding }>
  >();
  for (const rule of group.rules ?? []) {
    if (rule.enabled === false) continue;
    for (const binding of enrichedPropertyBindingsForRule(rule)) {
      if (!bindingHasResolvableRelationSemantics(binding)) continue;
      const key = relationBindingDedupeKey(binding);
      const list = byBinding.get(key) ?? [];
      list.push({ rule, binding });
      byBinding.set(key, list);
    }
  }
  return byBinding;
}

function evaluateRelationRuleExpression(
  rule: NonNullable<RuleGroup["rules"]>[number],
  relBinding: PropertyBinding,
  instances: DmsInstance[]
): boolean {
  const expression = rule.expression ?? "";
  const aggValues: Record<string, number | boolean> = {};
  for (const [fn, suffix] of Object.entries(RELATION_AGG_SUFFIX_MAP)) {
    const contextKey = `${relBinding.property}${suffix}`;
    if (!expression.includes(contextKey)) continue;
    const agg = computeRelationAggregation(
      instances,
      {
        function: fn as "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX",
        ...(relBinding.relationFilterCondition
          ? { condition: relBinding.relationFilterCondition }
          : {}),
      },
      relBinding.property
    );
    Object.assign(aggValues, agg.values);
  }

  const ctxKey = relationContextKeyForExpression(relBinding, expression);
  if (!ctxKey || !(ctxKey in aggValues)) return false;

  try {
    return Boolean(compileRuleExpression(expression)(aggValues));
  } catch {
    return false;
  }
}

function tryFireRelationBindingRule(
  instances: DmsInstance[],
  rulesForBinding: Array<{
    rule: NonNullable<RuleGroup["rules"]>[number];
    binding: PropertyBinding;
  }>
): PropertyBinding | undefined {
  for (const { rule, binding: relBinding } of rulesForBinding) {
    if (evaluateRelationRuleExpression(rule, relBinding, instances)) {
      return relBinding;
    }
  }
  return undefined;
}

function filterRelationInstancesForBinding(
  instances: DmsInstance[],
  binding: PropertyBinding
): DmsInstance[] {
  const filterBindings = binding.relationFilterBindings ?? [];
  if (filterBindings.length === 0 || instances.length === 0) return instances;
  return instances.filter((inst) =>
    filterBindings.every((fb) => {
      const val = inst.properties?.[fb.property];
      return val !== undefined && val !== null;
    })
  );
}

/**
 * Single-pass relation overlay evaluation — badges, fill color, and alert/report outputs.
 */
export function computeRelationOverlayForNode(
  shapeKey: string,
  blueprint: BlueprintDefinition | undefined,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>,
  assetRef: AssetRef | null,
  options?: RelationOverlayOptions
): RelationOverlayResult {
  const empty: RelationOverlayResult = { badgeOutputs: [], fill: undefined, alertOutputs: [] };
  if (!blueprint || !assetRef) return empty;

  const cacheShapeKeys = options?.shapeKeyCandidates?.length
    ? options.shapeKeyCandidates
    : [shapeKey];
  const assignedIds = resolveRelationAssignedGroupIdsForShape(shapeKey, blueprint, options);
  const groupById = new Map((blueprint.ruleGroups ?? []).map((g) => [g.id, g]));

  const firedByBinding = new Map<
    string,
    { groupId: string; binding: PropertyBinding; instances: DmsInstance[] }
  >();
  const informationalByBinding = new Map<
    string,
    { groupId: string; binding: PropertyBinding; instances: DmsInstance[] }
  >();
  const badgeOutputs: RuleOutput[] = [];
  const alertOutputs: RuleOutput[] = [];
  let fill: string | undefined;

  const cacheByBindingKey = new Map<string, RelationCacheEntry | undefined>();

  const lookupCached = (binding: PropertyBinding): RelationCacheEntry | undefined => {
    const bindingKey = relationBindingDedupeKey(binding);
    if (cacheByBindingKey.has(bindingKey)) {
      return cacheByBindingKey.get(bindingKey);
    }
    const cached = lookupRelationCacheEntryForCandidates(
      cacheShapeKeys,
      binding,
      assetRef,
      relationDataCache,
      relationDataByDedupe
    );
    cacheByBindingKey.set(bindingKey, cached);
    return cached;
  };

  for (const groupId of assignedIds) {
    const group = groupById.get(groupId);
    if (!group || isRuleGroupEffectivelyOff(group, blueprint.ruleBundles)) continue;

    for (const [bindingKey, rulesForBinding] of relationRulesByBindingInGroup(group)) {
      const binding = rulesForBinding[0]!.binding;
      const cached = lookupCached(binding);
      if (!cached) continue;

      if (cached.error) {
        if (!firedByBinding.has(bindingKey) && !informationalByBinding.has(bindingKey)) {
          badgeOutputs.push({
            id: groupId,
            relationError: {
              message: cached.error.message,
              view: binding.relationView!.externalId,
              linkProperty: binding.relationLinkProperty!,
            },
            metadata: { relationBadgeOverlay: "true" },
          });
        }
        continue;
      }

      const rawInstances = (cached.instances ?? []) as DmsInstance[];
      const instances = filterRelationInstancesForBinding(rawInstances, binding);
      if (instances.length === 0) continue;

      const firedBinding = tryFireRelationBindingRule(instances, rulesForBinding);
      if (firedBinding) {
        firedByBinding.set(bindingKey, { groupId, binding: firedBinding, instances });
        informationalByBinding.delete(bindingKey);
        continue;
      }

      if (!firedByBinding.has(bindingKey) && !informationalByBinding.has(bindingKey)) {
        informationalByBinding.set(bindingKey, { groupId, binding, instances });
      }
    }

    for (const rule of group.rules ?? []) {
      if (rule.enabled === false) continue;
      const relBinding = primaryRelationBindingForRule(rule);
      if (!relBinding?.relationView || !relBinding.relationLinkProperty) continue;

      const cached = lookupCached(relBinding);
      if (!cached) continue;
      if (cached.error) {
        alertOutputs.push({
          id: groupId,
          relationError: {
            message: cached.error.message,
            view: relBinding.relationView.externalId,
            linkProperty: relBinding.relationLinkProperty,
          },
        });
        continue;
      }

      const instances = filterRelationInstancesForBinding(
        (cached.instances ?? []) as DmsInstance[],
        relBinding
      );
      if (instances.length === 0) continue;

      if (!evaluateRelationRuleExpression(rule, relBinding, instances)) continue;

      const expression = rule.expression ?? "";
      const relationCount = relationFilteredInstanceCount(instances, relBinding);
      alertOutputs.push({
        id: groupId,
        expression,
        metadata: rule.metadata,
        ...(rule.output?.fill ? { fill: rule.output.fill } : {}),
        relationCount,
      });
      if (!fill && rule.output?.fill) {
        fill = rule.output.fill;
      }
    }
  }

  for (const { groupId, binding, instances } of firedByBinding.values()) {
    badgeOutputs.push({
      id: groupId,
      relationCount: relationFilteredInstanceCount(instances, binding),
      metadata: { relationBadgeOverlay: "true" },
    });
  }
  for (const [bindingKey, { groupId, binding, instances }] of informationalByBinding) {
    if (firedByBinding.has(bindingKey)) continue;
    badgeOutputs.push({
      id: groupId,
      relationCount: relationFilteredInstanceCount(instances, binding),
      metadata: { relationBadgeOverlay: "true" },
    });
  }

  return { badgeOutputs, fill, alertOutputs };
}

/**
 * Build relation badge RuleOutputs from the prefetch cache.
 * Respects group + bundle enabled state (same gates as computeRelationFillForNode).
 */
export function buildRelationBadgeOutputsFromCache(
  shapeKey: string,
  blueprint: BlueprintDefinition | undefined,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>,
  assetRef: AssetRef | null,
  options?: RelationOverlayOptions
): RuleOutput[] {
  return computeRelationOverlayForNode(
    shapeKey,
    blueprint,
    relationDataCache,
    relationDataByDedupe,
    assetRef,
    options
  ).badgeOutputs;
}

/** Diagram annotation rect keys from blueprint export (parentFileId + asset link — not canvas asset boxes). */
export function linkedDiagramAnnotationShapeKeysFromBlueprintExport(
  blueprint: BlueprintDefinition | undefined
): Set<string> {
  const out = new Set<string>();
  for (const raw of getFlatOrnateShapes(blueprint?.ornateShapes)) {
    const attrs = raw.attrs as { id?: string; coreAssetExternalId?: string };
    const shapeId = ornateExportShapeRuleKey(attrs, (raw as { id?: string }).id);
    if (!shapeId || !attrs.coreAssetExternalId) continue;
    if (!isAssetAnnotationTarget(raw.attrs)) continue;
    out.add(shapeId);
  }
  return out;
}

/** Linked shape keys from blueprint export (asset / TS / file). */
export function linkedShapeKeysFromBlueprintExport(
  blueprint: BlueprintDefinition | undefined
): Set<string> {
  const out = new Set<string>();
  for (const raw of getFlatOrnateShapes(blueprint?.ornateShapes)) {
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

/** Timeseries-linked shape keys for bulk-apply exclusion. */
export function timeseriesShapeKeysFromBlueprint(
  blueprint: BlueprintDefinition | undefined
): Set<string> {
  const out = new Set<string>();
  for (const raw of getFlatOrnateShapes(blueprint?.ornateShapes)) {
    const attrs = raw.attrs as { id?: string; coreTimeseriesExternalId?: string };
    const tsKey = ornateExportShapeRuleKey(attrs, (raw as { id?: string }).id);
    if (tsKey && attrs.coreTimeseriesExternalId) out.add(tsKey);
  }
  return out;
}

/**
 * Evaluate relation rule expressions for a node against the cache and return the fill color
 * from the first matching rule, or undefined when no rule fires.
 *
 * Mirrors the timeseries overlay pattern: fills are applied directly from the overlay,
 * not through the eval→canvas-apply path, so the Konva node reference is always exact.
 * Respects group + bundle enabled state (same gates as buildFiredRelationAlertOutputsFromCache).
 */
export function computeRelationFillForNode(
  shapeKey: string,
  assetRef: AssetRef,
  blueprint: BlueprintDefinition | undefined,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>,
  options?: RelationOverlayOptions
): string | undefined {
  return computeRelationOverlayForNode(
    shapeKey,
    blueprint,
    relationDataCache,
    relationDataByDedupe,
    assetRef,
    options
  ).fill;
}

/**
 * Relation segments for report / eval atom — only rules whose expression fired on cached
 * relation data. Respects group + bundle enabled state (unlike informational badge counts).
 */
export function buildFiredRelationAlertOutputsFromCache(
  shapeKey: string,
  blueprint: BlueprintDefinition | undefined,
  relationDataCache: Map<string, RelationCacheEntry>,
  relationDataByDedupe: Map<string, RelationCacheEntry>,
  assetRef: AssetRef | null,
  options?: RelationOverlayOptions
): RuleOutput[] {
  return computeRelationOverlayForNode(
    shapeKey,
    blueprint,
    relationDataCache,
    relationDataByDedupe,
    assetRef,
    options
  ).alertOutputs;
}

/** Linked keys for relation overlay — diagram annotation rects only (not canvas asset boxes). */
export function linkedShapeKeysForRelationOverlay(
  blueprint: BlueprintDefinition | undefined,
  stage: Konva.Stage | undefined
): Set<string> {
  const linkedSet = linkedDiagramAnnotationShapeKeysFromBlueprintExport(blueprint);
  if (!stage) return linkedSet;
  stage.find(".drawing").forEach((node) => {
    if (!isAssetAnnotationNode(node)) return;
    if (!resolveAssetRefFromKonvaNode(node, stage)) return;
    for (const key of ruleEvalShapeKeyCandidates(node, blueprint?.shapeRuleGroups)) {
      if (key) linkedSet.add(key);
    }
  });
  return linkedSet;
}
