import {
  readLatestThroughCache,
  useTimeSeriesLatestReadings,
} from "@/Blueprint/hooks/useQuery/timeSeriesLatestCache";
import { getAppSettingsFromNode, resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type {
  BlueprintDefinition,
  PropertyBinding,
  RuleGroup,
  RuleOutput,
} from "@/Blueprint/typings";
import { computeAffectedGroupIds } from "@/Blueprint/utils/rule-eval-sig-utils";
import {
  lookupPropertyBindingsForShape,
  ruleEvalShapeKeyCandidates,
} from "@/Blueprint/utils/rule-shape-keys";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { flattenOrnateExport } from "@/ornate/ornate";
import { fetchBindingValues, patchDatapointValues } from "@/utils/cdf/data-sources/binding-values";
import { buildDataSourceCatalog, isBindingForResource } from "@/utils/cdf/data-sources/catalog";
import type { InstanceRef } from "@/utils/cdf/data-sources/read-values";
import {
  type RuleValue,
  isDatapointExtractor,
  isVirtualLatestValueProperty,
} from "@/utils/cdf/data-sources/resolve-binding";
import type { ResourceKind } from "@/utils/cdf/data-sources/view-kind";
import { isRetryableDmsError } from "@/utils/cdf/dms-concurrency";
import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { Datapoints, Timeseries } from "@cognite/sdk";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import chroma from "chroma-js";
import {
  type MutableRefObject,
  startTransition,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useSetRecoilState } from "recoil";

import {
  pendingRuleGraphSnapshotRef,
  pendingToggleOnlyRef,
  skipSidebarPublishCountRef,
} from "@/Blueprint/state";
import {
  type RuleExpressionEvaluator,
  comparisonParts,
  compileRuleExpression,
  findMissingRuleBindings,
} from "@/Blueprint/utils/compileRuleExpression";
import { inheritDiagramAnnotationShapeRuleGroups } from "@/Blueprint/utils/getBulkRuleGroupIds";
import {
  collectAssetDrawingShapeKeysFromStage,
  collectDiagramAnnotationDrawingShapeKeysFromStage,
  enrichShapeLinkedRefFromKonvaStage,
  isFileUrlContainerShapeKey,
  resolveRelationEvalResult,
} from "@/Blueprint/utils/relation-badge-from-cache";
import type { DmsInstance, RelationQueryError } from "@/Blueprint/utils/relation-query";
import { buildRuleTargeting, rulesForKind } from "@/Blueprint/utils/rule-targeting";
import { isRuleGroupEffectivelyOff } from "@/Blueprint/utils/rule-toggle-utils";
import type { CogniteOrnate } from "@/ornate";
import { createLogger } from "@/utils/logger";

import { waitWhileNavigatorInteractionPaused } from "@/Blueprint/Navigator/navigator-interaction-gate";
import { computeRelationAggregation } from "@/Blueprint/utils/relation-aggregation";
import { buildPropertyBindingsByGroupId } from "@/Blueprint/utils/relation-icon-config";
import {
  RELATION_AGG_SUFFIX_MAP,
  relationContextKeyForExpression,
} from "@/Blueprint/utils/relation-rule-parse";

import {
  analyzeRuleValues,
  mergeKeyLists,
  ruleValueStatusAtom,
  ruleValueStatusSignature,
} from "@/Blueprint/RuleGroupDrawer/rule-value-status";
import { mergeEvalRowsForSidebarPublish } from "./relation-eval-atom-merge";
import { latestRuleEvaluationAtom, ruleEvaluationComputingAtom } from "./state";
import {
  type AttributeData,
  EAGER_RELATION_PREFETCH_MAX_UNIQUE_ASSETS,
  type EvalRuleGroupContext,
  type LinkSeed,
  type LinkedShapeAttrs,
  RULE_EVAL_REFRESH_MS,
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  type RuleEvalStageHydratedDetail,
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  type ShapeLinkOverride,
  TOGGLE_FETCH_SUPPRESS_MS,
  applyLinkOverrides,
  attributeDataFetchedAt,
  bindingsReferencedInRuleExpression,
  buildCandidateAssetViewReferences,
  buildParsedAttributesForRule,
  buildRuleBindingsKey,
  buildRuleEvaluationQueryKey,
  computeAttributeDataContentSig,
  computeRuleEnabledSig,
  countUniqueLinkedAssetRefs,
  executeRelationPrefetch,
  getAdditiveOnlyBindingGroupIds,
  hasNewPropertyBindingShapeKeys,
  hasNewRuleGroupsInSig,
  hasReverseRelationRules,
  incompleteRetryDelayMs,
  keepPriorForIncomplete,
  linkedRefFromShapeAttrs,
  linkedShapeKeysFromBlueprint,
  mergeDatapointsSeries,
  mergeResourcesByExternalId,
  recoilRuleGraphCaughtUp,
  requestedKeysByShape,
  requiredAssetBindingProperties,
  resolveBlueprintRefForEval,
  resolveEvalRuleGroupIdsForShape,
  resolveLinkedAssetSpaces,
  retainRemovedShapeBindings,
  ruleEvalDmConfigKey,
  ruleEvalFetchCacheHit,
  ruleEvalSourceSignature,
  seedBindingsFromSameResource,
  shapeRuleGroupsSignature,
  shouldSuppressFetchChangedAfterCachedPass,
  unresolvedHydratedShapeKeys,
  withLinkSeedBindings,
  withLinkSeedRuleGroups,
} from "./useRuleGroupEvaluation.lib";

/** The same gap in the values is not fetched for again sooner than this. */
const SELF_HEAL_REPEAT_MS = 60_000;
/** How long the self-heal check waits for another path's fetch to start first. */
const SELF_HEAL_DELAY_MS = 50;

export {
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  RULE_TOGGLE_CANVAS_VISIBLE_EVENT,
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  TOGGLE_FETCH_SUPPRESS_MS,
  buildRuleBindingsKey,
  buildRuleEvaluationQueryKey,
  computeRuleEnabledSig,
  executeRelationPrefetch,
  collectEnabledAssetScalarBindingPropertyKeys,
  getAdditiveOnlyBindingGroupIds,
  hasNewRuleGroupsInSig,
  hasReverseRelationRules,
  isDatapointExtractor,
  isVirtualLatestValueProperty,
  linkedAssetInstanceSpace,
  linkedShapeKeysFromBlueprint,
  mergeDatapointsSeries,
  mergeResourcesByExternalId,
  normalizeAttributeValue,
  parsePropertyBindings,
  resolveBlueprintRefForEval,
  ruleEvalDmConfigKey,
  ruleEvalFetchCacheHit,
  shouldSuppressFetchChangedAfterCachedPass,
} from "./useRuleGroupEvaluation.lib";

export { shapeKeysAssignedToGroups } from "./useRuleGroupEvaluation.lib";

const log = createLogger("useRuleGroupEvaluation");

/** Match Blueprint.tsx SIDEBAR_EVAL_DEFER_SHAPE_THRESHOLD — toggle passes only touch affected shapes. */
const TOGGLE_SIDEBAR_PUBLISH_MAX_ROWS = 150;

export type ScheduleRuleStateEvalDetail = {
  sig: string;
  blueprint?: BlueprintDefinition;
  source?: string;
};

type RelationDataCacheMap = Map<
  string,
  {
    instances?: unknown[];
    error?: RelationQueryError;
  }
>;

export type RuleGroupEvaluationExtras = {
  relationCacheEpoch: number;
  /** Bumped on rule toggle before Recoil catches up — drives RelationBadgeOverlay fill repaint. */
  overlayRulesEpoch: number;
  relationDataCacheRef: MutableRefObject<RelationDataCacheMap>;
  relationDataByDedupeRef: MutableRefObject<RelationDataCacheMap>;
  shapeLinkedRefByShapeKeyRef: MutableRefObject<Map<
    string,
    { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
  > | null>;
};

/** A link change that never gets values for its shape is evaluated after this long anyway. */
const LINK_PAINT_MAX_WAIT_MS = 10_000;

export const useRuleGroupEvaluation = (
  blueprint?: BlueprintDefinition,
  onSuccess?: (shapeKey: string, output: RuleOutput[]) => void,
  onError?: (shapeKey: string, error: string) => void,
  enabled = true,
  onBatchSuccess?: (
    outputs: Record<string, RuleOutput[]>,
    /** Called by Blueprint after visible canvas paint — do not schedule sidebar before this. */
    scheduleSidebarPublish?: () => void,
    /** Rule bindings from blueprintRef at eval time (React blueprint prop may lag behind). */
    propertyBindingsByGroupId?: Map<string, PropertyBinding[]>,
    options?: {
      forceRepaint?: boolean;
      runPassSource?: string;
      evaluatedKeys?: Set<string>;
      fullPass?: boolean;
    }
  ) => void,
  lastEvalRequestedAtRef?: MutableRefObject<number>,
  lastRuleToggleAtRef?: MutableRefObject<number>,
  ornateViewerRef?: MutableRefObject<CogniteOrnate | undefined>
) => {
  const setLatestRuleEvaluation = useSetRecoilState(latestRuleEvaluationAtom);
  const setRuleEvaluationComputing = useSetRecoilState(ruleEvaluationComputingAtom);
  const setRuleValueStatus = useSetRecoilState(ruleValueStatusAtom);
  const { ruleGroups = [], shapeRuleGroups, ruleBundles } = blueprint || {};
  const client = useCogniteSdk();
  const queryClient = useQueryClient();
  const { config: appDmConfig, isLoading: isAppConfigLoading } = useAppConfig();
  const queryFnBodyRef = useRef<() => Promise<AttributeData>>(async () => {
    throw new Error("rule eval queryFn not initialized");
  });

  const blueprintRef = useRef(blueprint);
  /** Holds persist() blueprint until Recoil rule graph catches up — render must not stomp blueprintRef. */
  const pendingStructuralBlueprintRef = useRef<BlueprintDefinition | undefined>(undefined);
  /** Recoil shapeRuleGroups when the pending snapshot was set: separates its own assignments from later live edits. */
  const pendingStructuralBaseSrgRef = useRef<Record<string, string[]> | undefined>(undefined);
  const recoilBlueprintRef = useRef(blueprint);
  recoilBlueprintRef.current = blueprint;
  // Only the rule graph needs bridging; shape assignments always come from the live blueprint.
  if (
    blueprint &&
    pendingStructuralBlueprintRef.current &&
    recoilRuleGraphCaughtUp(blueprint, pendingStructuralBlueprintRef.current)
  ) {
    pendingStructuralBlueprintRef.current = undefined;
    pendingStructuralBaseSrgRef.current = undefined;
  }
  blueprintRef.current = resolveBlueprintRefForEval(
    blueprint,
    pendingStructuralBlueprintRef.current,
    pendingStructuralBaseSrgRef.current
  );
  const lastProcessedDataUpdatedAtRef = useRef(0);
  const lastProcessedSrgSigRef = useRef<string | null>(null);
  const lastProcessedBindingsKeyRef = useRef<string | null>(null);
  const assignmentEvalTimerRef = useRef<number | undefined>(undefined);
  const lastProcessedRuleEnabledSigRef = useRef<string | null>(null);
  const ruleStateEvalTimerRef = useRef<number | undefined>(undefined);
  /** Wall time of last cached rule-state pass — suppress redundant fetchChanged evals. */
  const lastCachedRuleStatePassAtRef = useRef(0);
  const runPassRef = useRef<
    | ((
        pass: "fetch" | "assignments",
        affectedGroupIds?: Set<string> | null,
        onlyShapeKeys?: Set<string>
      ) => Promise<void>)
    | null
  >(null);
  const runPassSourceRef = useRef("unknown");
  const lastPassDataShapeKeysRef = useRef<Set<string> | null>(null);
  const lastPassDataSigRef = useRef<string | null>(null);
  const deferredFetchPassTimerRef = useRef<number | undefined>(undefined);
  /** Incremented on every runPass call — checked at each yield point to abort stale passes. */
  const runPassIdRef = useRef(0);
  /**
   * Per-shape eval result cache: maps a signature of (shapeKey + data + ruleEnabledSig) →
   * serialized RuleOutput[]. If the signature hasn't changed the Filtrex evaluation is skipped.
   * Cleared whenever rules/bundles change (ruleEnabledSig changes).
   */
  const evalResultCacheRef = useRef<Map<string, { sig: string; output: RuleOutput[] }>>(new Map());
  const lastCachedRuleEnabledSigRef = useRef<string | null>(null);
  /**
   * Cache for relation query results: maps shape + relation binding ID → { instances, error }
   */
  const relationDataCacheRef = useRef<
    Map<
      string,
      {
        instances?: unknown[];
        error?: RelationQueryError;
      }
    >
  >(new Map());
  /** Asset+view+linkProperty → query result (shape-key-independent fallback for eval). */
  const relationDataByDedupeRef = useRef<
    Map<
      string,
      {
        instances?: unknown[];
        error?: RelationQueryError;
      }
    >
  >(new Map());
  /** Bust relation query cache when rule binding definitions change (not on enable/disable). */
  const lastRelationPrefetchBindingsKeyRef = useRef<string | null>(null);
  const shapeLinkedRefByShapeKeyRef = useRef<Map<
    string,
    { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
  > | null>(null);

  const mergeStageLinkedRefs = useCallback((): number => {
    const stage = ornateViewerRef?.current?.stage;
    if (!stage) return 0;
    const target =
      shapeLinkedRefByShapeKeyRef.current ??
      new Map<
        string,
        { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
      >();
    const enriched = enrichShapeLinkedRefFromKonvaStage(
      stage,
      target,
      blueprintRef.current?.shapeRuleGroups
    );
    shapeLinkedRefByShapeKeyRef.current = target;
    return enriched;
  }, [ornateViewerRef]);
  /** Bumped when relation prefetch populates cache — drives RelationBadgeOverlay repaint. */
  const [relationCacheEpoch, setRelationCacheEpoch] = useState(0);
  const [overlayRulesEpoch, setOverlayRulesEpoch] = useState(0);
  const bumpRelationCacheEpoch = useCallback(() => {
    setRelationCacheEpoch((n) => n + 1);
    setOverlayRulesEpoch((n) => n + 1);
  }, []);

  const shapeRuleGroupsSig = useMemo(
    () => shapeRuleGroupsSignature(shapeRuleGroups),
    [shapeRuleGroups]
  );

  // Tracks only enabled/disabled state of rule groups and bundles. Changing this never requires a
  // new network fetch (CDF data is unchanged) — we can re-run the eval loop immediately with cached
  // queryResult.data, cutting toggle→visual latency from ~5s to ~100ms.
  const ruleEnabledSig = useMemo(
    () => computeRuleEnabledSig(ruleGroups, ruleBundles),
    [ruleGroups, ruleBundles]
  );

  // Values only go stale when a rule reads datapoints (a chip's latest value, or a datapoint read
  // through a relation from an asset); then they are fetched again on an interval.
  const readsDatapoints = useMemo(
    () =>
      (ruleGroups ?? []).some((group) =>
        (group.rules ?? []).some((rule) =>
          (rule.propertyBinding ?? []).some(
            (binding) =>
              binding.relationType !== "reverse_direct" &&
              (isDatapointExtractor(binding.extractor) ||
                isVirtualLatestValueProperty(binding.property))
          )
        )
      ),
    [ruleGroups]
  );

  // Store callbacks in refs to avoid dependency issues
  const onSuccessRef = useRef(onSuccess);
  const onErrorRef = useRef(onError);
  const onBatchSuccessRef = useRef(onBatchSuccess);
  /** Wall time when the latest queryFn finished — used for accurate B1 scheduling-gap logs. */
  const queryFnEndedAtRef = useRef<number>(0);
  /** Survives React Query refetch clears — used for incremental binding fetch + cache hits. */
  const lastSuccessfulAttributeDataRef = useRef<AttributeData | null>(null);
  const lastSuccessfulBindingsKeyRef = useRef<string | null>(null);
  const lastSuccessfulSrgSigRef = useRef<string | null>(null);
  const lastSuccessfulEnabledSigRef = useRef<string | null>(null);
  const lastSuccessfulDmKeyRef = useRef<string | null>(null);
  /** When the cached values were fetched; the periodic refresh refetches once they are this old. */
  const lastSuccessfulFetchAtRef = useRef<number>(0);
  /** When each removed shape's values were first carried over (see retainRemovedShapeBindings). */
  const retainedBindingsSinceRef = useRef<Map<string, number>>(new Map());
  /** Next queryFn run skips the cache-hit shortcut (hydrated shapes the last fetch missed). */
  const forceRuleEvalFetchRef = useRef(false);
  const hydratedRefetchedKeysRef = useRef<Set<string>>(new Set());
  /** Fetches running now: the self-heal check never restarts one (a refetch would cancel it). */
  const fetchesInFlightRef = useRef(0);
  /** Retry of a fetch with failed reads (2 s, 5 s, 15 s, then every 60 s). */
  const incompleteRetryTimerRef = useRef<number | undefined>(undefined);
  const incompleteRetryAttemptsRef = useRef(0);
  const unmountedRef = useRef(false);
  /** Last self-heal request (missing values signature, when): the same gap is not chased in a loop. */
  const selfHealRef = useRef<{ sig: string; at: number } | null>(null);
  const selfHealTimerRef = useRef<number | undefined>(undefined);
  const ruleValueStatusSigRef = useRef("");
  /** Definitions behind the rule views (property display names), from the last fetch's catalog. */
  const bindingDefinitionsRef = useRef<
    ReadonlyMap<string, { properties: Array<{ identifier: string; displayName?: string }> }>
  >(new Map());
  /**
   * Links the user just changed, straight from the live canvas. `blueprintRef` can still be the
   * pre-link blueprint for a render or two, so the fetch trusts these until the blueprint agrees.
   */
  const linkOverridesRef = useRef<Map<string, ShapeLinkOverride>>(new Map());
  /** Kind of every rule view, from the last fetch's catalog (targeting waits for it). */
  const bindingViewKindsRef = useRef<ReadonlyMap<string, ResourceKind | undefined> | undefined>(
    undefined
  );
  /**
   * Shapes the user just linked or unlinked, with when. Each gets a small pass of its own once the
   * data and the shape's rule groups it needs have landed (see the link-paint effect): Blueprint
   * holds a big pass's results back (seconds for the shapes, minutes for the sidebar).
   */
  const linkPaintKeysRef = useRef<Map<string, number>>(new Map());
  /**
   * Shapes linked to an asset another shape already uses: they paint from that shape's values at
   * once, in every pass, until the link's own fetch has been confirmed (see the link-paint effect).
   */
  const linkSeedsRef = useRef<Map<string, LinkSeed>>(new Map());
  /** Ends a seed of a link that went away, taking back the donor instance it put in the ref map. */
  const dropLinkSeedRef = useRef((key: string) => {
    const seed = linkSeedsRef.current.get(key);
    if (!seed) return;
    linkSeedsRef.current.delete(key);
    const refs = shapeLinkedRefByShapeKeyRef.current;
    if (refs?.get(key) === seed.linkedRef) refs.delete(key);
  });
  const linkedKeysWithOverrides = (bp: BlueprintDefinition | undefined): Set<string> => {
    const keys = linkedShapeKeysFromBlueprint(bp);
    for (const [key, link] of linkOverridesRef.current) {
      if (link) keys.add(key);
      else keys.delete(key);
    }
    return keys;
  };
  useEffect(() => {
    onSuccessRef.current = onSuccess;
    onErrorRef.current = onError;
    onBatchSuccessRef.current = onBatchSuccess;
  }, [onSuccess, onError, onBatchSuccess]);

  const lastEvalBlueprintIdRef = useRef<string | undefined>(undefined);
  useEffect(() => {
    const id = blueprint?.externalId ?? blueprint?.id;
    if (!id || id === lastEvalBlueprintIdRef.current) return;
    lastEvalBlueprintIdRef.current = id;
    lastProcessedDataUpdatedAtRef.current = 0;
    lastProcessedSrgSigRef.current = null;
    lastProcessedBindingsKeyRef.current = null;
    lastSuccessfulAttributeDataRef.current = null;
    lastSuccessfulBindingsKeyRef.current = null;
    lastSuccessfulSrgSigRef.current = null;
    lastSuccessfulEnabledSigRef.current = null;
    lastSuccessfulDmKeyRef.current = null;
    retainedBindingsSinceRef.current.clear();
    hydratedRefetchedKeysRef.current.clear();
    linkOverridesRef.current.clear();
    linkPaintKeysRef.current.clear();
    linkSeedsRef.current.clear();
    lastProcessedRuleEnabledSigRef.current = null;
    pendingStructuralBlueprintRef.current = undefined;
    pendingStructuralBaseSrgRef.current = undefined;
    evalResultCacheRef.current.clear();
    relationDataCacheRef.current.clear();
    relationDataByDedupeRef.current.clear();
    lastRelationPrefetchBindingsKeyRef.current = null;
    setLatestRuleEvaluation([]);
  }, [blueprint?.externalId, blueprint?.id, setLatestRuleEvaluation]);

  useEffect(() => {
    if (!blueprint || !client || !hasReverseRelationRules(blueprint)) return;

    const currentBlueprintId = blueprint.externalId ?? blueprint.id;
    let cancelled = false;

    const runPrefetch = async () => {
      const bp = blueprintRef.current ?? blueprint;
      if (!bp) return;

      const assetViewCfg = resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "Asset");
      const tsViewCfg = resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "Time Series");
      const fileViewCfg = resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "File");

      const shapeLinkedRefByShapeKey = new Map<
        string,
        { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
      >();
      for (const raw of flattenOrnateExport(bp?.ornateShapes)) {
        const attrs = raw.attrs as LinkedShapeAttrs & { id?: string };
        if (!attrs?.id) continue;
        const linkedRef = linkedRefFromShapeAttrs(attrs, {
          assetSpace: assetViewCfg?.space,
          timeSeriesSpace: tsViewCfg?.space,
          fileSpace: fileViewCfg?.space,
        });
        if (linkedRef) shapeLinkedRefByShapeKey.set(String(attrs.id), linkedRef);
      }

      enrichShapeLinkedRefFromKonvaStage(
        ornateViewerRef?.current?.stage,
        shapeLinkedRefByShapeKey,
        bp?.shapeRuleGroups
      );

      const eagerCatalog = await buildDataSourceCatalog(client, {
        kind: "asset",
        configuredView: assetViewCfg,
        ruleGroups: bp?.ruleGroups,
      });
      await resolveLinkedAssetSpaces(
        client,
        shapeLinkedRefByShapeKey,
        buildCandidateAssetViewReferences(
          assetViewCfg,
          bp?.ruleGroups,
          eagerCatalog.bindingViewKinds
        )
      );

      if (cancelled) return;

      const linkedShapeKeySetEarly = linkedKeysWithOverrides(bp);
      const allPrefetchShapeKeys = new Set<string>([
        ...Object.keys(bp?.shapeRuleGroups || {}),
        ...linkedShapeKeySetEarly,
      ]);
      const eagerPrefetchStage = ornateViewerRef?.current?.stage;
      for (const key of collectAssetDrawingShapeKeysFromStage(
        eagerPrefetchStage,
        bp?.shapeRuleGroups
      )) {
        allPrefetchShapeKeys.add(key);
        linkedShapeKeySetEarly.add(key);
      }
      for (const key of collectDiagramAnnotationDrawingShapeKeysFromStage(
        eagerPrefetchStage,
        bp?.shapeRuleGroups
      )) {
        allPrefetchShapeKeys.add(key);
        linkedShapeKeySetEarly.add(key);
      }

      if (cancelled) return;

      const isGroupSuppressedInPass = (rg: RuleGroup): boolean =>
        isRuleGroupEffectivelyOff(rg, bp?.ruleBundles);

      // Set the bindings key BEFORE fetching so runPass("fetch") doesn't wipe
      // the cache we're about to populate. Without this, the sequence is:
      //   eager prefetch populates cache → runPass("fetch") sees null key → clears cache.
      const prefetchBindingsKey = buildRuleBindingsKey(bp.ruleGroups);
      lastRelationPrefetchBindingsKeyRef.current = prefetchBindingsKey;

      const eagerContext: EvalRuleGroupContext = {
        blueprint: bp,
        effectiveShapeRuleGroups: inheritDiagramAnnotationShapeRuleGroups({
          ornateShapes: bp.ornateShapes ?? [],
          shapeRuleGroups: bp.shapeRuleGroups ?? {},
          ruleGroups: bp.ruleGroups ?? [],
          ruleBundles: bp.ruleBundles,
        }),
        stage: eagerPrefetchStage,
        targeting: buildRuleTargeting(bp, eagerCatalog.bindingViewKinds),
        linkedRefByShapeKey: shapeLinkedRefByShapeKey,
      };

      const uniqueAssetCount = countUniqueLinkedAssetRefs(shapeLinkedRefByShapeKey);
      const eagerPrefetchAllAssets = uniqueAssetCount <= EAGER_RELATION_PREFETCH_MAX_UNIQUE_ASSETS;

      await waitWhileNavigatorInteractionPaused();
      if (cancelled) return;

      await executeRelationPrefetch({
        queryClient,
        bp,
        client,
        shapeLinkedRef: shapeLinkedRefByShapeKey,
        ruleGroups: bp.ruleGroups ?? [],
        shapeRuleGroups: bp.shapeRuleGroups,
        allPrefetchShapeKeys,
        ruleGroupIdsForShape: (key) => resolveEvalRuleGroupIdsForShape(key, eagerContext),
        relationDataCacheRef,
        relationDataByDedupeRef,
        evalResultCacheRef,
        blueprintRef,
        isGroupSuppressedInPass,
        currentBlueprintId,
        skipAssignmentCheck: eagerPrefetchAllAssets,
        stage: ornateViewerRef?.current?.stage,
      });

      if (cancelled) return;

      shapeLinkedRefByShapeKeyRef.current = shapeLinkedRefByShapeKey;
      bumpRelationCacheEpoch();

      // Bust the per-shape eval cache so the assignments pass below re-evaluates with the
      // freshly populated relation cache. Without this, the cache hit uses results from the
      // initial empty-cache eval pass (before relation data arrived), ignoring relation fills.
      evalResultCacheRef.current.clear();

      // Relation data is now in cache — trigger an assignments-only eval pass so badges
      // render immediately without waiting for a user action (rule toggle) or the next
      // background refetch cycle. runPassRef is null until the first main eval query
      // completes; if it fires first (before prefetch), this triggers the follow-up pass.
      // If it hasn't fired yet, the main eval will pick up the cached data directly.
      runPassRef.current?.("assignments");
    };

    const scheduleEagerRelationPrefetch = (fn: () => void) => {
      if (typeof window !== "undefined" && typeof window.requestIdleCallback === "function") {
        window.requestIdleCallback(() => fn(), { timeout: 4000 });
      } else {
        window.setTimeout(fn, 200);
      }
    };

    scheduleEagerRelationPrefetch(() => {
      if (!cancelled) void runPrefetch();
    });

    return () => {
      cancelled = true;
    };
    // Dep: blueprint identity + relation binding definitions change → re-prefetch.
    // Using blueprint id (not the whole object) prevents re-firing on every shallow
    // blueprint update (e.g. rule assignments), which would queue multiple lock chains.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    buildRuleBindingsKey(blueprint?.ruleGroups),
    blueprint?.externalId ?? blueprint?.id,
    client,
    appDmConfig,
  ]);

  // Always-current ref so the ruleState useEffect can read the latest sig without adding it as dep
  const ruleEnabledSigRef = useRef(ruleEnabledSig);
  ruleEnabledSigRef.current = ruleEnabledSig;

  // The query key intentionally excludes ruleGroups, ruleBundles, and their enabled flags.
  // Toggling a rule/bundle only changes which shapes are coloured — it never changes the
  // underlying CDF data (assets, time series, datapoints). Those toggles are handled entirely
  // by the ruleState cached-pass (ruleEnabledSig effect) with zero network requests.
  // Including ruleGroups/ruleBundles here caused React Query to treat every toggle as a cache
  // miss and fire a fresh 700ms–7s fetch for data that hadn't changed (B2, G3.17).
  // Structural changes (new rule IDs, new shapes, DM config) do still bust the cache correctly.
  const ruleBindingsKey = useMemo(() => buildRuleBindingsKey(ruleGroups), [ruleGroups]);

  const ruleEvaluationQueryKey = useMemo(
    () => buildRuleEvaluationQueryKey(blueprint, appDmConfig),
    [shapeRuleGroups, blueprint?.ornateShapes, ruleBindingsKey, appDmConfig]
  );

  const refetchRuleEvalRef = useRef<() => unknown>(() => undefined);
  /** Reads again after a failed read: the next fetch skips the cache shortcut. */
  const scheduleIncompleteRetry = (incomplete: boolean) => {
    window.clearTimeout(incompleteRetryTimerRef.current);
    incompleteRetryTimerRef.current = undefined;
    if (!incomplete) {
      incompleteRetryAttemptsRef.current = 0;
      return;
    }
    if (unmountedRef.current) return;
    const delay = incompleteRetryDelayMs(incompleteRetryAttemptsRef.current);
    incompleteRetryAttemptsRef.current += 1;
    incompleteRetryTimerRef.current = window.setTimeout(() => {
      incompleteRetryTimerRef.current = undefined;
      if (unmountedRef.current) return;
      forceRuleEvalFetchRef.current = true;
      void refetchRuleEvalRef.current();
    }, delay);
  };

  queryFnBodyRef.current = async () => {
    fetchesInFlightRef.current += 1;
    try {
      return await ruleEvalFetchBody();
    } finally {
      fetchesInFlightRef.current -= 1;
    }
  };
  const ruleEvalFetchBody = async (): Promise<AttributeData> => {
    const bp = blueprintRef.current ?? blueprint;
    const evalRuleGroups = bp?.ruleGroups ?? [];
    const evalShapeRuleGroups = bp?.shapeRuleGroups;
    const currentBindingsKey = buildRuleBindingsKey(evalRuleGroups);

    // A changed link needs a fresh fetch even when no shape's rule groups changed.
    const currentSrgSig = ruleEvalSourceSignature(evalShapeRuleGroups, bp?.ornateShapes);
    const currentEnabledSig = computeRuleEnabledSig(evalRuleGroups, bp?.ruleBundles);
    const currentDmKey = ruleEvalDmConfigKey(appDmConfig);
    const cachedAttributeData = lastSuccessfulAttributeDataRef.current;
    const bindingsKeyMatch = lastSuccessfulBindingsKeyRef.current === currentBindingsKey;
    const srgSigMatch = lastSuccessfulSrgSigRef.current === currentSrgSig;
    const enabledSigMatch = lastSuccessfulEnabledSigRef.current === currentEnabledSig;
    const dmKeyMatch = lastSuccessfulDmKeyRef.current === currentDmKey;
    const forceFetch = forceRuleEvalFetchRef.current;
    forceRuleEvalFetchRef.current = false;
    if (
      !forceFetch &&
      ruleEvalFetchCacheHit({
        hasCachedData: cachedAttributeData != null,
        bindingsKeyMatch,
        srgSigMatch,
        enabledSigMatch,
        dmKeyMatch,
        cachedAgeMs: Date.now() - lastSuccessfulFetchAtRef.current,
      })
    ) {
      log.debug("Rule eval fetch skipped — bindings unchanged (cache hit)");
      return cachedAttributeData!;
    }

    // request→start is logged in runPass("fetch") in the eval useEffect, not here.
    log.debug("Rule eval fetch starting");
    const assetViewCfg = resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "Asset");
    const tsViewCfg = resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "Time Series");
    const fileViewCfg = resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "File");

    /** Linked DMS instance (space + externalId) per shape — required for correct instances.retrieve. */
    const shapeLinkedRefByShapeKey = new Map<
      string,
      { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
    >();
    for (const raw of flattenOrnateExport(bp?.ornateShapes)) {
      const attrs = raw.attrs as LinkedShapeAttrs & { id?: string };
      if (!attrs?.id) continue;
      const linkedRef = linkedRefFromShapeAttrs(attrs, {
        assetSpace: assetViewCfg?.space,
        timeSeriesSpace: tsViewCfg?.space,
        fileSpace: fileViewCfg?.space,
      });
      if (linkedRef) shapeLinkedRefByShapeKey.set(String(attrs.id), linkedRef);
    }

    enrichShapeLinkedRefFromKonvaStage(
      ornateViewerRef?.current?.stage,
      shapeLinkedRefByShapeKey,
      bp?.shapeRuleGroups
    );

    applyLinkOverrides(shapeLinkedRefByShapeKey, linkOverridesRef.current, bp?.ornateShapes, {
      assetSpace: assetViewCfg?.space,
      tsSpace: tsViewCfg?.space,
    });

    // One catalog per fetch: which kind each rule view is (shared with cards and the agent). Rule
    // targeting and value reading wait for it, so a view's kind never changes between passes.
    const assetCatalog = client
      ? await buildDataSourceCatalog(client, {
          kind: "asset",
          configuredView: assetViewCfg,
          ruleGroups: evalRuleGroups,
        })
      : undefined;
    const bindingViewKinds = assetCatalog?.bindingViewKinds;
    bindingViewKindsRef.current = bindingViewKinds;
    if (assetCatalog) bindingDefinitionsRef.current = assetCatalog.definitions;

    // Instance spaces: the link's own space when the node has data there, else the first space the
    // configured view (then each rule view) holds it in. Stale spaces from copied blueprints are common.
    if (client) {
      await resolveLinkedAssetSpaces(
        client,
        shapeLinkedRefByShapeKey,
        buildCandidateAssetViewReferences(assetViewCfg, evalRuleGroups, bindingViewKinds)
      );
    }

    // Store shapeLinkedRefByShapeKey for use in runPass (relation data fetching)
    shapeLinkedRefByShapeKeyRef.current = shapeLinkedRefByShapeKey;

    const ruleGroupById = new Map(evalRuleGroups.map((ruleSet) => [ruleSet.id, ruleSet]));
    // Fetch for every group whatever its on/off state, so the cache is complete for any toggle.
    const fetchContext: EvalRuleGroupContext = {
      blueprint: bp,
      effectiveShapeRuleGroups: inheritDiagramAnnotationShapeRuleGroups({
        ornateShapes: bp?.ornateShapes ?? [],
        shapeRuleGroups: evalShapeRuleGroups ?? {},
        ruleGroups: evalRuleGroups,
        ruleBundles: bp?.ruleBundles,
      }),
      stage: ornateViewerRef?.current?.stage,
      targeting: buildRuleTargeting(
        { ruleGroups: evalRuleGroups, ruleBundles: bp?.ruleBundles },
        bindingViewKinds
      ),
      linkedRefByShapeKey: shapeLinkedRefByShapeKey,
    };
    const bindingsByShape = new Map<string, PropertyBinding[]>();
    const shapeKeysForBindings = new Set<string>([
      ...Object.keys(evalShapeRuleGroups || {}),
      ...shapeLinkedRefByShapeKey.keys(),
    ]);

    const priorFetchData = lastSuccessfulAttributeDataRef.current;
    const priorBindingsKey = lastSuccessfulBindingsKeyRef.current;
    const addedBindingGroupIds = getAdditiveOnlyBindingGroupIds(
      priorBindingsKey,
      currentBindingsKey
    );
    const useIncrementalFetch =
      priorFetchData != null && addedBindingGroupIds != null && addedBindingGroupIds.size > 0;

    // Every shape is looked at either way: which shapes a new group applies to is decided by its
    // targeting below (the per-group filter), not by stored assignments. Diagram annotation boxes
    // never have stored assignments, so choosing by those left them without the new group's values.
    const shapesToResolve = [...shapeKeysForBindings];

    const fetchStage = ornateViewerRef?.current?.stage;
    // Shapes present when the fetch started; only absent ones keep their prior values.
    const presentShapeKeysAtFetch = new Set<string>(shapeKeysForBindings);
    for (const node of fetchStage?.find(".drawing") ?? []) {
      for (const key of ruleEvalShapeKeyCandidates(node, evalShapeRuleGroups)) {
        presentShapeKeysAtFetch.add(key);
      }
    }
    for (const shapeKey of shapesToResolve) {
      const linkedRef = shapeLinkedRefByShapeKey.get(shapeKey);
      if (!linkedRef) continue;

      const ruleSetIds = resolveEvalRuleGroupIdsForShape(shapeKey, fetchContext);

      const bindings: PropertyBinding[] = [];
      for (const ruleSetId of ruleSetIds || []) {
        if (useIncrementalFetch && !addedBindingGroupIds!.has(ruleSetId)) {
          continue;
        }
        const ruleSet = ruleGroupById.get(ruleSetId);
        // Don't filter by enabled or suppression here — fetch bindings for ALL groups so the
        // cache is complete for any toggle state (D1 disables all on load; enabled is enforced in runPass).
        if (!ruleSet) {
          continue;
        }
        // Only the rules that run on this shape's kind (an asset rule never reads a chip).
        for (const rule of rulesForKind(ruleSet, linkedRef.resourceType, bindingViewKinds)) {
          // Don't filter by rule.enabled — D1 disables all rules on load; fetch all bindings
          // so the cache is complete. enabled is enforced in runPass.
          if (rule.propertyBinding?.length) {
            bindings.push(...rule.propertyBinding);
          }
        }
      }
      if (bindings.length > 0) {
        bindingsByShape.set(shapeKey, bindings);
      }
    }
    // Each binding's value, read and resolved by the shared data-source code (the agent's rule tools
    // and the cards read through the same code).
    const fetched: Awaited<ReturnType<typeof fetchBindingValues>> = client
      ? await fetchBindingValues(client, {
          bindingsByShape,
          linkedRefs: shapeLinkedRefByShapeKey,
          timeSeriesView: tsViewCfg,
          bindingViewKinds,
          // Through the shared per-series cache: rules use the very value the chip shows.
          readLatest: (refs, failures) =>
            readLatestThroughCache(queryClient, client, refs, tsViewCfg, failures),
        })
      : {
          valuesByShape: {},
          timeseries: [],
          datapoints: [],
          latestByInstance: new Map(),
          ownDatapointBindingsByShape: new Map(),
          datapointSourcesByShape: {},
          complete: true,
          incompleteByShape: {},
        };
    // A failed read is not "no value": it is painted with what there is, not recorded as asked
    // for, and read again (backoff). A missing `complete` (a test double) counts as complete.
    const incompleteByShape = fetched.incompleteByShape ?? {};
    const fetchIncomplete = fetched.complete === false || assetCatalog?.complete === false;
    const requestedNow = client
      ? requestedKeysByShape(
          bindingsByShape,
          (shapeKey, binding) =>
            isBindingForResource(
              binding,
              shapeLinkedRefByShapeKey.get(shapeKey)?.resourceType ?? "asset",
              bindingViewKinds
            ),
          incompleteByShape
        )
      : {};
    const propertyBindingsByShape = fetched.valuesByShape;
    const mergedTimeseries: Timeseries[] = fetched.timeseries;
    // Keyed by space and externalId: the same externalId in two spaces is two series.
    const datapointsByExternalId = new Map<string, Datapoints>(
      fetched.datapoints.map((series) => {
        const inst = (series as { instanceId?: { space?: string } }).instanceId;
        return [`${inst?.space ?? ""}/${String(series.externalId)}`, series];
      })
    );

    queryFnEndedAtRef.current = performance.now();

    if (useIncrementalFetch && priorFetchData) {
      const mergedBindings: Record<string, Record<string, RuleValue>> = {
        ...(priorFetchData.propertyBindingsByShape ?? {}),
      };
      const priorIncomplete: Record<string, string[]> = {};
      for (const [shapeKey, keys] of Object.entries(priorFetchData.incompleteByShape ?? {})) {
        const settled = new Set(requestedNow[shapeKey] ?? []);
        const left = keys.filter((key) => !settled.has(key));
        if (left.length > 0) priorIncomplete[shapeKey] = left;
      }
      const mergedIncomplete = mergeKeyLists(priorIncomplete, incompleteByShape);
      for (const [shapeKey, values] of Object.entries(propertyBindingsByShape)) {
        mergedBindings[shapeKey] = { ...(mergedBindings[shapeKey] ?? {}), ...values };
      }
      const mergedResult: AttributeData = {
        assets: priorFetchData.assets,
        timeseries: mergeResourcesByExternalId(priorFetchData.timeseries, mergedTimeseries),
        datapoints: mergeDatapointsSeries(priorFetchData.datapoints, [
          ...datapointsByExternalId.values(),
        ]),
        propertyBindingsByShape: mergedBindings,
        datapointSources: {
          ...(priorFetchData.datapointSources ?? {}),
          ...fetched.datapointSourcesByShape,
        },
        requestedByShape: mergeKeyLists(priorFetchData.requestedByShape, requestedNow),
        incompleteByShape: mergedIncomplete,
        fetchedAt: Date.now(),
      };
      lastSuccessfulAttributeDataRef.current = mergedResult;
      lastSuccessfulBindingsKeyRef.current = currentBindingsKey;
      lastSuccessfulSrgSigRef.current = currentSrgSig;
      lastSuccessfulEnabledSigRef.current = currentEnabledSig;
      lastSuccessfulDmKeyRef.current = currentDmKey;
      lastSuccessfulFetchAtRef.current = Date.now();
      scheduleIncompleteRetry(fetchIncomplete || Object.keys(mergedIncomplete).length > 0);
      return mergedResult;
    }

    const fullResult: AttributeData = {
      assets: [],
      timeseries: mergedTimeseries,
      datapoints: [...datapointsByExternalId.values()],
      propertyBindingsByShape: retainRemovedShapeBindings({
        prior: priorFetchData?.propertyBindingsByShape,
        fresh: keepPriorForIncomplete(
          propertyBindingsByShape,
          priorFetchData?.propertyBindingsByShape,
          incompleteByShape
        ),
        presentKeys: presentShapeKeysAtFetch,
        retainedSince: retainedBindingsSinceRef.current,
        now: Date.now(),
      }),
      datapointSources: fetched.datapointSourcesByShape,
      requestedByShape: requestedNow,
      incompleteByShape,
      fetchedAt: Date.now(),
    };
    lastSuccessfulAttributeDataRef.current = fullResult;
    lastSuccessfulBindingsKeyRef.current = currentBindingsKey;
    lastSuccessfulSrgSigRef.current = currentSrgSig;
    lastSuccessfulEnabledSigRef.current = currentEnabledSig;
    lastSuccessfulDmKeyRef.current = currentDmKey;
    lastSuccessfulFetchAtRef.current = Date.now();
    scheduleIncompleteRetry(fetchIncomplete);
    return fullResult;
  };

  const ruleEvalQueryEnabled = enabled && !isAppConfigLoading;

  const queryResult = useQuery<AttributeData>({
    queryKey: ruleEvaluationQueryKey,
    queryFn: () => queryFnBodyRef.current(),
    enabled: ruleEvalQueryEnabled,
    refetchInterval: ruleEvalQueryEnabled && readsDatapoints ? RULE_EVAL_REFRESH_MS : false,
    staleTime: 5 * 60 * 1000,
    retry: (failureCount, error: unknown) => {
      if (isRetryableDmsError(error) && failureCount < 4) {
        return true;
      }
      return failureCount < 2;
    },
    retryDelay: (attemptIndex) => Math.min(500 * 2 ** attemptIndex, 8000),
  });
  // Always-current ref for the ruleState effect to read without adding queryResult.data as dep
  const queryResultDataRef = useRef(queryResult.data);
  queryResultDataRef.current = queryResult.data;
  // When the values were fetched (a patched-in reading does not count as a fetch).
  const queryDataUpdatedAtRef = useRef(0);
  queryDataUpdatedAtRef.current = attributeDataFetchedAt(
    queryResult.data,
    queryResult.dataUpdatedAt ?? 0
  );

  // Latest values of the series the rules read, from the shared cache (refreshed every 30 s while
  // anything shows them). A newer reading is patched into the evaluation data, which repaints
  // with the value the chip and the cards show, without reading anything else again.
  const latestSeriesRefs = useMemo(() => {
    const refs: InstanceRef[] = [];
    for (const list of Object.values(queryResult.data?.datapointSources ?? {})) {
      for (const source of list) refs.push(source.series);
    }
    return refs;
  }, [queryResult.data?.datapointSources]);
  const latestReadings = useTimeSeriesLatestReadings(
    latestSeriesRefs,
    resolvedAppView(appDmConfig ?? getAppSettingsFromNode(), "Time Series")
  );
  useEffect(() => {
    if (latestReadings.readings.size === 0) return;
    const data = queryClient.getQueryData<AttributeData>(ruleEvaluationQueryKey);
    if (!data?.propertyBindingsByShape || !data.datapointSources) return;
    const patched = patchDatapointValues(
      data.propertyBindingsByShape,
      data.datapointSources,
      latestReadings.readings
    );
    if (patched === data.propertyBindingsByShape) return;
    const next: AttributeData = { ...data, propertyBindingsByShape: patched };
    if (lastSuccessfulAttributeDataRef.current === data)
      lastSuccessfulAttributeDataRef.current = next;
    // Moves dataUpdatedAt, so the data-change effect runs a values pass.
    queryClient.setQueryData(ruleEvaluationQueryKey, next);
  }, [latestReadings.dataUpdatedAt, latestReadings.readings, queryClient, ruleEvaluationQueryKey]);

  // Run eval loop only when fetch data or shape assignments change — not on rule toggle
  // (ruleGroups/ruleBundles); toggles must wait for refetch so we do not block the UI with a
  // stale-data pass before isFetching becomes true.
  useEffect(() => {
    if (!queryResult.data) return;

    const dataAt = queryResult.dataUpdatedAt ?? 0;
    const fetchChanged = dataAt !== lastProcessedDataUpdatedAtRef.current;
    const srgChanged =
      lastProcessedSrgSigRef.current !== null &&
      shapeRuleGroupsSig !== lastProcessedSrgSigRef.current;
    const evalBp = blueprintRef.current ?? blueprint;
    const currentBindingsKey = buildRuleBindingsKey(evalBp?.ruleGroups);
    const bindingsChanged =
      lastProcessedBindingsKeyRef.current !== null &&
      currentBindingsKey !== lastProcessedBindingsKeyRef.current;

    if (!fetchChanged && !srgChanged) return;

    const runPass = async (
      pass: "fetch" | "assignments",
      affectedGroupIds?: Set<string> | null,
      onlyShapeKeys?: Set<string>
    ) => {
      const myPassId = ++runPassIdRef.current;
      // A filtered pass only re-evaluates some shapes; the deferred pass must still run for the rest.
      const coversAllShapes =
        onlyShapeKeys == null && (affectedGroupIds == null || affectedGroupIds.size === 0);
      if (coversAllShapes && deferredFetchPassTimerRef.current !== undefined) {
        window.clearTimeout(deferredFetchPassTimerRef.current);
        deferredFetchPassTimerRef.current = undefined;
      }
      mergeStageLinkedRefs();
      // A seed outlives its link override (the refetch drops that once the blueprint agrees); it
      // ends when the confirming fetch lands for its shape or the link is changed or removed.
      const linkSeeds = linkSeedsRef.current;
      // While a new query key refetches, the last successful fetch keeps passes colouring.
      const fetchedData =
        queryResultDataRef.current ?? lastSuccessfulAttributeDataRef.current ?? queryResult.data!;
      lastPassDataShapeKeysRef.current = new Set(
        Object.keys(fetchedData?.propertyBindingsByShape ?? {})
      );
      lastPassDataSigRef.current = computeAttributeDataContentSig(fetchedData);
      // Just-linked shapes paint from the values of the shape already on that asset until their
      // own fetch lands; the signatures above stay those of the fetched data.
      const attrData = fetchedData
        ? withLinkSeedBindings(fetchedData, linkSeeds, queryDataUpdatedAtRef.current)
        : fetchedData;
      for (const [key, seed] of linkSeeds) {
        shapeLinkedRefByShapeKeyRef.current?.set(key, seed.linkedRef);
      }
      const bp = blueprintRef.current
        ? withLinkSeedRuleGroups(blueprintRef.current, linkSeeds)
        : blueprintRef.current;
      const ruleGroups = bp?.ruleGroups ?? [];
      const shapeRuleGroups = bp?.shapeRuleGroups;
      // Use bp.ruleBundles (blueprintRef = new state) not the React-closure ruleBundles (old state).
      const bpRuleBundles = bp?.ruleBundles ?? [];
      const isGroupSuppressedInPass = (rg: RuleGroup): boolean =>
        isRuleGroupEffectivelyOff(rg, bpRuleBundles);

      const passKinds = bindingViewKindsRef.current;
      const passContext: EvalRuleGroupContext = {
        blueprint: bp,
        effectiveShapeRuleGroups: inheritDiagramAnnotationShapeRuleGroups({
          ornateShapes: bp?.ornateShapes ?? [],
          shapeRuleGroups: shapeRuleGroups ?? {},
          ruleGroups,
          ruleBundles: bp?.ruleBundles,
        }),
        stage: ornateViewerRef?.current?.stage,
        targeting: buildRuleTargeting({ ruleGroups, ruleBundles: bp?.ruleBundles }, passKinds),
        linkedRefByShapeKey: shapeLinkedRefByShapeKeyRef.current,
      };
      const ruleGroupIdsForShape = (key: string) =>
        resolveEvalRuleGroupIdsForShape(key, passContext);
      const linkedShapeKeySetEarly = linkedKeysWithOverrides(bp);
      const allPrefetchShapeKeys = new Set<string>([
        ...Object.keys(shapeRuleGroups || {}),
        ...linkedShapeKeySetEarly,
      ]);
      const prefetchStage = ornateViewerRef?.current?.stage;
      for (const key of collectAssetDrawingShapeKeysFromStage(prefetchStage, shapeRuleGroups)) {
        allPrefetchShapeKeys.add(key);
        linkedShapeKeySetEarly.add(key);
      }
      for (const key of collectDiagramAnnotationDrawingShapeKeysFromStage(
        prefetchStage,
        shapeRuleGroups
      )) {
        allPrefetchShapeKeys.add(key);
        linkedShapeKeySetEarly.add(key);
      }

      if (pass === "fetch") {
        const relationBindingsKey = buildRuleBindingsKey(bp?.ruleGroups);
        // Track binding key for eager-prefetch coordination — do NOT wipe relation caches here.
        // DMS data is keyed by asset+view+linkProperty (dedupe), not rule group id. Clearing on
        // binding changes caused badge colors to flash then disappear while refetching unchanged data.
        lastRelationPrefetchBindingsKeyRef.current = relationBindingsKey;

        // "toggle → eval loop start": set by scheduleRefetch in Blueprint.tsx, consumed once here.
        // Measured in the eval useEffect (not queryFn) so it covers the dedup case: when React
        // Query returns the in-flight promise for a refetch() called during an ongoing fetch,
        // no new queryFn starts, but this effect still fires when that fetch completes.
        const requestedAt = lastEvalRequestedAtRef?.current ?? 0;
        if (requestedAt > 0) {
          log.debug(`Rule eval request→eval: ${(performance.now() - requestedAt).toFixed(0)}ms`);
          lastEvalRequestedAtRef!.current = 0;
        }
        if (queryFnEndedAtRef.current > 0) {
          const schedulingGapMs = performance.now() - queryFnEndedAtRef.current;
          if (schedulingGapMs < 10_000) {
            log.debug(`Rule eval scheduling gap: ${schedulingGapMs.toFixed(0)}ms`);
          }
        }

        const shapeLinkedRef = shapeLinkedRefByShapeKeyRef.current;
        const currentBlueprintId = bp?.externalId ?? bp?.id;
        await executeRelationPrefetch({
          queryClient,
          bp,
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
          stage: prefetchStage,
          skipAssignmentCheck: false,
        });
        bumpRelationCacheEpoch();
      }
      if (pass === "assignments") {
        log.debug("Rule eval assignments-only pass");
        // Annotation inheritance can populate shapeRuleGroups AFTER the initial
        // runPass("fetch") already ran and found no assignments. If relation rules
        // exist and the cache is empty, fetch now so the eval loop has data.
        const hasRelation = hasReverseRelationRules(bp);
        if (hasRelation && relationDataCacheRef.current.size === 0) {
          log.debug("Rule eval assignments pass: relation cache empty, fetching relation data");
          const shapeLinkedRef = shapeLinkedRefByShapeKeyRef.current;
          const currentBlueprintId = bp?.externalId ?? bp?.id;
          await executeRelationPrefetch({
            queryClient,
            bp,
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
            stage: prefetchStage,
            skipAssignmentCheck: false,
          });
          bumpRelationCacheEpoch();
        }
      }

      setRuleEvaluationComputing(true);

      // Clear the per-shape cache when rules changed (toggle/enable/disable) OR when this is
      // a user-triggered pass (ruleState source). Background fetch passes reuse the cache.
      // Use blueprintRef (always current) rather than ruleEnabledSigRef (Recoil, can lag behind
      // by several seconds) so post-toggle wave-2 passes don't see a false sig mismatch.
      const _bpForSig = blueprintRef.current;
      const currentRuleEnabledSig = _bpForSig
        ? computeRuleEnabledSig(_bpForSig.ruleGroups, _bpForSig.ruleBundles)
        : (ruleEnabledSigRef.current ?? "");
      const isToggleTriggered = runPassSourceRef.current.startsWith("ruleState");
      const isEagerNewGroup = runPassSourceRef.current === "eager-new-group";
      const sigChanged = lastCachedRuleEnabledSigRef.current !== currentRuleEnabledSig;
      // Re-evaluate Filtrex on rule toggle/expression change, but keep relation DMS cache —
      // clearing it here ran AFTER the fetch phase and caused every shape to miss relation data.
      if (isToggleTriggered || sigChanged || isEagerNewGroup) {
        evalResultCacheRef.current.clear();
        lastCachedRuleEnabledSigRef.current = currentRuleEnabledSig;
      }

      // Cache compiled expressions for this evaluation pass.
      const compiledExpressionCache = new Map<string, RuleExpressionEvaluator>();
      const getCompiledExpression = (key: string, expr: string, knownProperties: string[]) => {
        const cacheKey = `${key}::${knownProperties.join("\0")}`;
        if (!compiledExpressionCache.has(cacheKey)) {
          compiledExpressionCache.set(cacheKey, compileRuleExpression(expr, knownProperties));
        }
        return compiledExpressionCache.get(cacheKey)!;
      };

      const effectiveShapeRuleGroups = passContext.effectiveShapeRuleGroups;
      const linkedShapeKeySet = linkedKeysWithOverrides(bp);
      const allEvalShapeKeys = new Set<string>([
        ...Object.keys(shapeRuleGroups || {}),
        ...linkedShapeKeySet,
      ]);
      const evalStage = ornateViewerRef?.current?.stage;
      for (const drawingKey of collectAssetDrawingShapeKeysFromStage(evalStage, shapeRuleGroups)) {
        allEvalShapeKeys.add(drawingKey);
      }
      for (const drawingKey of collectDiagramAnnotationDrawingShapeKeysFromStage(
        evalStage,
        shapeRuleGroups
      )) {
        allEvalShapeKeys.add(drawingKey);
        linkedShapeKeySet.add(drawingKey);
      }
      for (const key of [...allEvalShapeKeys]) {
        if (isFileUrlContainerShapeKey(bp, key)) {
          allEvalShapeKeys.delete(key);
        }
      }

      const evalRuleGroupContext = passContext;

      // For ruleState-only passes, skip shapes that have no assignment to any changed group.
      // If affectedGroupIds is null, a bulk-apply group changed → must evaluate all shapes.
      let evalShapeKeys = new Set(allEvalShapeKeys);
      if (affectedGroupIds != null && affectedGroupIds.size > 0) {
        evalShapeKeys = new Set(
          [...allEvalShapeKeys].filter((k) =>
            resolveEvalRuleGroupIdsForShape(k, evalRuleGroupContext).some((id) =>
              affectedGroupIds.has(id)
            )
          )
        );
      }

      // Yield every chunk so the main thread can process click/pan events between batches.
      // Without this, 3360 shapes × N rules blocks the event loop for ~12s.
      const EVAL_CHUNK_SIZE = 200;
      const _sched =
        typeof globalThis !== "undefined"
          ? (globalThis as typeof globalThis & { scheduler?: { yield?: () => Promise<void> } })
              .scheduler
          : undefined;
      const yieldToMain = (): Promise<void> =>
        typeof _sched?.yield === "function"
          ? _sched.yield()
          : new Promise<void>((r) => setTimeout(r, 0));

      if (!onlyShapeKeys) {
        // Until the link-paint effect has what it needs, a pass here would publish the group with
        // no fired rule for these shapes and Blueprint could commit that over the real result.
        // Seeded shapes already have their values, and a full pass that skipped them would wipe
        // their paint, so they stay in.
        for (const key of linkPaintKeysRef.current.keys()) {
          if (!linkSeeds.has(key)) evalShapeKeys.delete(key);
        }
      }
      if (onlyShapeKeys) {
        // Includes shapes that just lost their link: they evaluate to nothing and clear.
        evalShapeKeys = new Set(
          [...onlyShapeKeys].filter((k) => !isFileUrlContainerShapeKey(bp, k))
        );
      }

      // What the enabled groups need per shape, against what the fetch asked for. A value nobody
      // asked for (an import, a box that arrived after the fetch) is fetched now, whatever the cache
      // says; the pass paints with what it has meanwhile. Also says why a rule paints nothing.
      if (!onlyShapeKeys) {
        const groupIdsByShape = new Map<string, string[]>();
        const analysis = analyzeRuleValues({
          ruleGroups,
          shapeKeys: allEvalShapeKeys,
          linkedRefs: shapeLinkedRefByShapeKeyRef.current,
          kinds: passKinds,
          groupIdsForShape: (key) => {
            let ids = groupIdsByShape.get(key);
            if (!ids) {
              ids = resolveEvalRuleGroupIdsForShape(key, evalRuleGroupContext);
              groupIdsByShape.set(key, ids);
            }
            return ids;
          },
          isGroupOff: isGroupSuppressedInPass,
          data: fetchedData,
          displayNameFor: (binding) => {
            for (const def of bindingDefinitionsRef.current.values()) {
              const named = def.properties.find(
                (p) => p.identifier === binding.property && p.displayName
              );
              if (named) return named.displayName;
            }
            return undefined;
          },
        });
        const statusSig = ruleValueStatusSignature(analysis.status);
        if (statusSig !== ruleValueStatusSigRef.current) {
          ruleValueStatusSigRef.current = statusSig;
          setRuleValueStatus(analysis.status);
        }
        if (analysis.missing.size > 0) {
          const missingSig = [...analysis.missing]
            .map(([key, keys]) => `${key}:${[...keys].sort().join(",")}`)
            .sort()
            .join("|");
          // A moment later, so a fetch another path is starting for the same reason (a link, a
          // hydrated sheet) is not cancelled and restarted by this one.
          window.clearTimeout(selfHealTimerRef.current);
          selfHealTimerRef.current = window.setTimeout(() => {
            selfHealTimerRef.current = undefined;
            if (unmountedRef.current || fetchesInFlightRef.current > 0) return;
            const last = selfHealRef.current;
            if (last && last.sig === missingSig && Date.now() - last.at <= SELF_HEAL_REPEAT_MS) {
              return;
            }
            selfHealRef.current = { sig: missingSig, at: Date.now() };
            log.debug(`Rule eval: ${analysis.missing.size} shape(s) lack values — fetching`);
            forceRuleEvalFetchRef.current = true;
            void refetchRuleEvalRef.current();
          }, SELF_HEAL_DELAY_MS);
        }
      }

      const evalShapeArray = [...evalShapeKeys];
      const result: { shapeKey: string; output: RuleOutput[]; errors: string[] }[] = [];
      for (let chunkStart = 0; chunkStart < evalShapeArray.length; chunkStart += EVAL_CHUNK_SIZE) {
        const chunk = evalShapeArray.slice(chunkStart, chunkStart + EVAL_CHUNK_SIZE);
        for (const shapeKey of chunk) {
          const errors: string[] = [];
          const bindingValues = lookupPropertyBindingsForShape(
            shapeKey,
            attrData.propertyBindingsByShape,
            effectiveShapeRuleGroups
          );
          const assignedGroupIds = resolveEvalRuleGroupIdsForShape(shapeKey, evalRuleGroupContext);

          // Per-shape eval cache: skip Filtrex if enabled assignments + data haven't changed since last pass.
          const enabledAssignedIds = assignedGroupIds.filter((id) => {
            const g = ruleGroups.find((r) => r.id === id);
            return g != null && !isGroupSuppressedInPass(g);
          });
          const shapeCacheSig = `${currentRuleEnabledSig}|${enabledAssignedIds.join(",")}|${JSON.stringify(bindingValues ?? null)}`;
          const cached = evalResultCacheRef.current.get(shapeKey);
          if (cached && cached.sig === shapeCacheSig) {
            result.push({ shapeKey, output: cached.output, errors: [] });
            continue;
          }

          const expandedRuleSets = assignedGroupIds
            .map((id) => ruleGroups.find((r) => r.id === id))
            .filter((rs) => rs && !isGroupSuppressedInPass(rs)) as RuleGroup[];

          const shapeLink = shapeLinkedRefByShapeKeyRef.current?.get(shapeKey);
          const ruleSetOutputs = (expandedRuleSets || []).map((ruleSet) => {
            // Only the rules that run on the shape's kind: an asset rule never paints a chip.
            const rulesToEval = (
              shapeLink
                ? rulesForKind(ruleSet, shapeLink.resourceType, passKinds)
                : ruleSet.rules || []
            ).filter((r) => r.enabled !== false);
            const allRulesOutput = rulesToEval.map<RuleOutput>((rule) => {
              const propertyBindings = rule.propertyBinding || [];
              const ruleBindingPropertyNames = propertyBindings.map((b) =>
                b.relationType === "reverse_direct"
                  ? (relationContextKeyForExpression(b, rule.expression) ?? b.property)
                  : b.property
              );
              const propertyBindingsInExpression = bindingsReferencedInRuleExpression(
                propertyBindings,
                rule.expression,
                ruleBindingPropertyNames
              );

              const parsedAttributesInExpression: Record<string, string | number | boolean> = {
                ...buildParsedAttributesForRule(
                  propertyBindings,
                  rule.expression,
                  bindingValues,
                  ruleBindingPropertyNames
                ),
              };

              // Process all relation bindings if present (use pre-fetched data from fetch phase)
              const relationBindings = propertyBindings.filter(
                (b) => b.relationType === "reverse_direct"
              );
              for (const relationBinding of relationBindings) {
                if (!relationBinding.relationView || !relationBinding.relationLinkProperty)
                  continue;

                const relationResult = resolveRelationEvalResult(
                  shapeKey,
                  relationBinding,
                  bp,
                  relationDataCacheRef.current,
                  relationDataByDedupeRef.current,
                  shapeLinkedRefByShapeKeyRef.current,
                  evalStage,
                  shapeRuleGroups
                );
                if (relationResult) {
                  if (relationResult.error) {
                    return {
                      relationError: {
                        message: relationResult.error.message,
                        view: relationBinding.relationView.externalId,
                        linkProperty: relationBinding.relationLinkProperty,
                      },
                    };
                  }

                  const instances = (relationResult.instances ?? []) as DmsInstance[];
                  const filterBindings = relationBinding.relationFilterBindings || [];
                  let filteredInstances = instances;
                  if (filterBindings.length > 0 && instances.length > 0) {
                    filteredInstances = instances.filter((inst: unknown) => {
                      const instObj = inst as { properties?: Record<string, unknown> };
                      const props = instObj.properties || {};
                      return filterBindings.every((fb) => {
                        const val = props[fb.property];
                        return val !== undefined && val !== null;
                      });
                    });
                  }

                  try {
                    // Compute ALL aggregation functions whose context keys appear in the expression.
                    // A single binding may serve COUNT (no filter) AND ANY/ALL (with filter condition)
                    // when multiple conditions reference the same relation property.
                    for (const [fn, suffix] of Object.entries(RELATION_AGG_SUFFIX_MAP)) {
                      const contextKey = `${relationBinding.property}${suffix}`;
                      if (!rule.expression.includes(contextKey)) continue;
                      const aggregationResult = computeRelationAggregation(
                        filteredInstances,
                        {
                          function: fn as "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX",
                          ...(relationBinding.relationFilterCondition
                            ? { condition: relationBinding.relationFilterCondition }
                            : {}),
                        },
                        relationBinding.property
                      );
                      if (aggregationResult.errors && aggregationResult.errors.length > 0) {
                        return {
                          relationError: {
                            message: aggregationResult.errors[0],
                            view: relationBinding.relationView.externalId,
                            linkProperty: relationBinding.relationLinkProperty,
                          },
                        };
                      }
                      Object.assign(parsedAttributesInExpression, aggregationResult.values);
                    }
                  } catch (error) {
                    const msg = error instanceof Error ? error.message : String(error);
                    log.error("Relation aggregation error:", msg);
                    return {
                      relationError: {
                        message: msg,
                        view: relationBinding.relationView.externalId,
                        linkProperty: relationBinding.relationLinkProperty,
                      },
                    };
                  }
                }
              }

              // Check if all required properties for the rule are available
              const requiredProperties = propertyBindingsInExpression.map((b) =>
                b.relationType === "reverse_direct"
                  ? (relationContextKeyForExpression(b, rule.expression) ?? b.property)
                  : b.property
              );
              const missingProperties = requiredProperties.filter(
                (prop) => !(prop in parsedAttributesInExpression)
              );

              // Detect properties referenced in expression but missing from property bindings.
              // Identifiers on one side of comparisons are often unquoted string literals
              // (e.g. `Active`, `N/A`) — see findMissingRuleBindings in compileRuleExpression.
              // For relation bindings, resolve the suffixed context key (e.g. activities_count)
              // so the checker recognises it as declared — the base property "activities" wouldn't match.
              const missingBindings = findMissingRuleBindings(
                rule.expression,
                ruleBindingPropertyNames,
                ruleBindingPropertyNames
              );

              if (missingBindings.length > 0) {
                const errorMsg = `Missing bindings: ${missingBindings.join(", ")} - Add property bindings in rule configuration`;
                return { error: errorMsg };
              }

              // If any bound property has no data yet (datapoint not loaded, instance not found,
              // or shape not linked to a timeseries), silently skip the rule. The binding IS
              // correctly configured — the data is just unavailable for this shape right now.
              const missingDataProperties = propertyBindingsInExpression.filter((binding) => {
                if (binding.relationType === "reverse_direct") {
                  const ctxKey = relationContextKeyForExpression(binding, rule.expression);
                  return ctxKey ? !(ctxKey in parsedAttributesInExpression) : true;
                }
                return !(binding.property in parsedAttributesInExpression);
              });
              if (missingDataProperties.length > 0) {
                return {} as RuleOutput;
              }

              try {
                // Skip rule if required properties are missing
                if (missingProperties.length > 0) {
                  log.warn(`Skipping rule ${rule.id} - missing properties:`, missingProperties);
                  return {} as RuleOutput;
                }

                const calculateResult = () => {
                  // Guard against empty or invalid expressions to prevent infinite loops
                  if (!rule.expression || rule.expression.trim() === "") {
                    log.warn(`Skipping empty rule expression for rule ${rule.id}`);
                    return false; // Don't apply rule if expression is empty
                  }

                  // `min <= x <= max`: both halves must hold (the same split as `ruleFires`).
                  const halves = comparisonParts(rule.expression);
                  if (halves.length === 2) {
                    const [expressionMin, expressionMax] = halves;
                    const evalFuncMin = getCompiledExpression(
                      `${rule.id}::min::${expressionMin}`,
                      expressionMin,
                      ruleBindingPropertyNames
                    );
                    const evalFuncMax = getCompiledExpression(
                      `${rule.id}::max::${expressionMax}`,
                      expressionMax,
                      ruleBindingPropertyNames
                    );
                    return (
                      Boolean(evalFuncMin(parsedAttributesInExpression)) &&
                      Boolean(evalFuncMax(parsedAttributesInExpression))
                    );
                  }
                  const evalFunc = getCompiledExpression(
                    `${rule.id}::${rule.expression}`,
                    rule.expression,
                    ruleBindingPropertyNames
                  );

                  return Boolean(evalFunc(parsedAttributesInExpression));
                };

                const result: boolean = calculateResult();

                if (typeof result !== "boolean") {
                  return {} as RuleOutput;
                }

                if (result === true) {
                  // Relation rules: fill is applied to the speech-bubble badge by RelationBadgeOverlay,
                  // not to the annotation rect via canvas-apply. Strip fill from eval output.
                  const hasRelationBinding = propertyBindings.some(
                    (b) => b.relationType === "reverse_direct"
                  );
                  if (hasRelationBinding) {
                    const relBinding = propertyBindings.find(
                      (b) => b.relationType === "reverse_direct"
                    );
                    const ctxKey =
                      relBinding && rule.expression
                        ? relationContextKeyForExpression(relBinding, rule.expression)
                        : undefined;
                    const ctxVal =
                      ctxKey != null ? parsedAttributesInExpression[ctxKey] : undefined;
                    const relationCount =
                      typeof ctxVal === "number" && Number.isFinite(ctxVal) ? ctxVal : undefined;
                    return {
                      expression: rule.expression,
                      metadata: rule.metadata,
                      ...(relationCount != null ? { relationCount } : {}),
                    };
                  }
                  if (rule.type === "gradient") {
                    const expressionAttribute = (comparisonParts(rule.expression)[1] ?? "")
                      .split("<=")[0]
                      .trim();
                    const attributeValue = parsedAttributesInExpression[expressionAttribute];
                    const getColorFromScale = (value: number) => {
                      const colorScale = chroma
                        .scale(rule.output.colorScale)
                        .domain(rule.output.colorDomain);

                      const valueToPercentage =
                        rule.output.gradientMax && rule.output.gradientMin
                          ? (value - rule.output.gradientMin) /
                            (rule.output.gradientMax - rule.output.gradientMin)
                          : 0;
                      return colorScale(valueToPercentage).css();
                    };
                    const numericValue =
                      typeof attributeValue === "number"
                        ? attributeValue
                        : typeof attributeValue === "string"
                          ? Number(attributeValue)
                          : Number.NaN;
                    return {
                      ...rule.output,
                      fill: getColorFromScale(Number.isFinite(numericValue) ? numericValue : 0),
                      expression: rule.expression,
                      metadata: rule.metadata,
                    };
                  }
                  return {
                    ...rule.output,
                    expression: rule.expression,
                    metadata: rule.metadata,
                  };
                }

                return {} as RuleOutput;
              } catch (e: unknown) {
                const msg = e instanceof Error ? e.message : String(e);
                errors.push(msg);
                return { error: msg };
              }
            });
            // Exclude per-rule error stubs from group merge — a sibling rule's missing-binding
            // error must not poison Carbon Steel fill (Metallurgy multi-rule groups).
            const paintableRuleOutputs = allRulesOutput.filter((o) => !o.error);
            return Object.assign({ id: ruleSet.id }, ...paintableRuleOutputs) as RuleOutput;
          });
          evalResultCacheRef.current.set(shapeKey, { sig: shapeCacheSig, output: ruleSetOutputs });
          result.push({
            shapeKey,
            output: ruleSetOutputs,
            errors,
          });
        } // end for shapeKey in chunk
        if (chunkStart + EVAL_CHUNK_SIZE < evalShapeArray.length) {
          await yieldToMain();
          // Abort if a newer runPass was started during the yield.
          if (runPassIdRef.current !== myPassId) {
            return;
          }
        }
      } // end chunk loop

      // Build batch outputs for canvas callback
      const batchOutputs: Record<string, RuleOutput[]> = {};
      result.forEach((x) => {
        if (x.errors && x.errors.length > 0 && onErrorRef.current) {
          x.errors.forEach((error) => {
            onErrorRef.current!(x.shapeKey, error);
          });
        } else {
          if (onSuccessRef.current) onSuccessRef.current(x.shapeKey, x.output); // keep compat
          batchOutputs[x.shapeKey] = x.output;
        }
      });
      // Canvas first — Blueprint runs scheduleSidebarPublish only after visible paint completes.
      const publishSidebarEval = () => {
        // Toggle-only: skip full-sidebar publish (3900+ rows → ~19s React commits). Partial
        // publish for affected shapes keeps Alerts tab in sync; large bulk toggles rely on
        // canvasRuleGroupResults (committed immediately in Blueprint.tsx on toggle).
        if (pendingToggleOnlyRef.current) {
          if (result.length > 0 && result.length <= TOGGLE_SIDEBAR_PUBLISH_MAX_ROWS) {
            startTransition(() => {
              setLatestRuleEvaluation((prev) =>
                mergeEvalRowsForSidebarPublish(prev ?? undefined, result, blueprintRef.current)
              );
            });
          }
          return;
        }
        if (skipSidebarPublishCountRef.current > 0) {
          skipSidebarPublishCountRef.current -= 1;
          log.debug(
            `Rule eval sidebar publish skipped (structural defer, ${skipSidebarPublishCountRef.current} remaining)`
          );
          return;
        }

        startTransition(() => {
          setLatestRuleEvaluation((prev) =>
            mergeEvalRowsForSidebarPublish(prev ?? undefined, result, blueprintRef.current)
          );
        });
      };
      const evalPropertyBindingsByGroupId = buildPropertyBindingsByGroupId(bp?.ruleGroups);
      if (bp) {
        lastProcessedRuleEnabledSigRef.current = computeRuleEnabledSig(
          bp.ruleGroups,
          bp.ruleBundles
        );
      }
      onBatchSuccessRef.current?.(batchOutputs, publishSidebarEval, evalPropertyBindingsByGroupId, {
        forceRepaint: isToggleTriggered || isEagerNewGroup,
        runPassSource: runPassSourceRef.current,
        evaluatedKeys: new Set(result.map((x) => x.shapeKey)),
        fullPass: coversAllShapes,
      });

      // Defer computing atom update to avoid setState during render
      setTimeout(() => {
        setRuleEvaluationComputing(false);
      }, 0);
    };

    // Expose runPass via ref so the separate ruleState useEffect (which has only ruleEnabledSig
    // as dep) can call it without being re-registered on every render.
    runPassRef.current = runPass;

    // A deferred pass runs through `runPassRef`, so it uses the latest pass (and its blueprint),
    // not the one this effect run captured.
    const scheduleDeferredFetchPass = (delayMs: number) => {
      deferredFetchPassTimerRef.current = window.setTimeout(() => {
        deferredFetchPassTimerRef.current = undefined;
        runPassSourceRef.current = "deferred-fetch";
        void (runPassRef.current ?? runPass)("fetch");
      }, delayMs);
    };
    if (fetchChanged) {
      const hadPendingRuleStateTimer = ruleStateEvalTimerRef.current !== undefined;
      const togglePending = (lastEvalRequestedAtRef?.current ?? 0) > 0;
      lastProcessedDataUpdatedAtRef.current = dataAt;
      lastProcessedSrgSigRef.current = shapeRuleGroupsSig;
      lastProcessedBindingsKeyRef.current = currentBindingsKey;
      // Do not sync lastProcessedRuleEnabledSigRef here — Recoil ruleEnabledSig can lag behind
      // pendingRuleGraphSnapshotRef; stomping before suppress guards caused scheduleRuleStatePass
      // to skip the next user toggle while canvas still showed the prior pass.
      window.clearTimeout(assignmentEvalTimerRef.current);
      const msSinceToggle = lastRuleToggleAtRef?.current
        ? performance.now() - lastRuleToggleAtRef.current
        : Number.POSITIVE_INFINITY;
      if (msSinceToggle < TOGGLE_FETCH_SUPPRESS_MS && !bindingsChanged) {
        const hasNewKeys = hasNewPropertyBindingShapeKeys(
          lastPassDataShapeKeysRef.current,
          queryResult.data
        );
        if (hasNewKeys) {
          log.debug(
            "Rule eval fetchChanged inside suppress window has new shape keys — running immediately"
          );
          if (deferredFetchPassTimerRef.current !== undefined) {
            window.clearTimeout(deferredFetchPassTimerRef.current);
            deferredFetchPassTimerRef.current = undefined;
          }
          if (ruleStateEvalTimerRef.current !== undefined) {
            window.clearTimeout(ruleStateEvalTimerRef.current);
            ruleStateEvalTimerRef.current = undefined;
          }
          runPassSourceRef.current = "main-fetchChanged";
          void runPass("fetch");
          return;
        }

        const currentDataSig = computeAttributeDataContentSig(queryResult.data);
        const dataSigChanged =
          lastPassDataSigRef.current !== null && lastPassDataSigRef.current !== currentDataSig;
        if (dataSigChanged && deferredFetchPassTimerRef.current === undefined) {
          log.debug(
            "Rule eval fetchChanged inside suppress window has changed content — scheduling deferred fetch pass"
          );
          scheduleDeferredFetchPass(Math.max(0, TOGGLE_FETCH_SUPPRESS_MS - msSinceToggle));
        }

        log.debug(
          `Rule eval fetchChanged suppressed — ${msSinceToggle.toFixed(0)}ms since toggle (cached pass is sufficient)`
        );
        if (!srgChanged) return;
      } else {
        // A toggle cached pass is already scheduled (~100ms). Do not cancel it or run a redundant
        // network fetch pass on top when React Query dataUpdatedAt bumps during the same interaction.
        if (togglePending && hadPendingRuleStateTimer) {
          return;
        }
        if (shouldSuppressFetchChangedAfterCachedPass(lastCachedRuleStatePassAtRef.current)) {
          // A refresh with new values still paints, once the window is over.
          const changed =
            lastPassDataSigRef.current !== null &&
            lastPassDataSigRef.current !== computeAttributeDataContentSig(queryResult.data);
          if (changed && deferredFetchPassTimerRef.current === undefined) {
            scheduleDeferredFetchPass(
              Math.max(
                0,
                TOGGLE_FETCH_SUPPRESS_MS -
                  (performance.now() - lastCachedRuleStatePassAtRef.current)
              )
            );
          }
          return;
        }
        if (deferredFetchPassTimerRef.current !== undefined) {
          window.clearTimeout(deferredFetchPassTimerRef.current);
          deferredFetchPassTimerRef.current = undefined;
        }
        if (ruleStateEvalTimerRef.current !== undefined) {
          log.debug("[main eval effect] fetchChanged — CANCELLING ruleState timer");
        }
        window.clearTimeout(ruleStateEvalTimerRef.current);
        ruleStateEvalTimerRef.current = undefined;
        runPassSourceRef.current = "main-fetchChanged";
        runPass("fetch");
        return;
      }
    }

    if (srgChanged) {
      // New rule bindings need fetchChanged eval — not an assignments-only pass on stale cache.
      if (queryResult.isFetching || bindingsChanged) {
        return;
      }
      // Stamp lastRuleToggleAtRef so the TOGGLE_FETCH_SUPPRESS_MS guard suppresses any
      // main-fetchChanged pass triggered by the DMS refetch that follows this mutation.
      // Without this, deletion → emitSaveEvent → DMS write → React Query refetch → full 4s eval.
      if (lastRuleToggleAtRef) lastRuleToggleAtRef.current = performance.now();
      window.clearTimeout(assignmentEvalTimerRef.current);
      assignmentEvalTimerRef.current = window.setTimeout(() => {
        assignmentEvalTimerRef.current = undefined;
        lastProcessedSrgSigRef.current = shapeRuleGroupsSig;
        // Re-stamp here so the 10s suppress window starts when the mutation actually commits,
        // not when srgChanged was first detected. DMS refetch can arrive 10-20s after deletion.
        if (lastRuleToggleAtRef) lastRuleToggleAtRef.current = performance.now();
        runPass("assignments");
      }, 400);
      return () => {
        if (assignmentEvalTimerRef.current != null) {
          window.clearTimeout(assignmentEvalTimerRef.current);
        }
      };
    }
  }, [
    queryResult.data,
    queryResult.dataUpdatedAt,
    queryResult.isFetching,
    shapeRuleGroupsSig,
    setLatestRuleEvaluation,
    setRuleEvaluationComputing,
  ]);

  // A link change gets its own small pass once what it needs is in: the refetch that carries the
  // shape's values (newer than the link), and the rule groups the link assigned (the blueprint
  // prop can trail the link event). A pass run earlier would publish a group with no fired rule.
  // Other passes leave these shapes out until then. If the values never come (nothing bound), the
  // shape is evaluated anyway after LINK_PAINT_MAX_WAIT_MS.
  const paintLinkKeysRef = useRef((_keys: Set<string>, _fetchLanded: boolean) => {});
  paintLinkKeysRef.current = (keys: Set<string>, fetchLanded: boolean) => {
    for (const key of keys) {
      linkPaintKeysRef.current.delete(key);
      // Once the fetch the link asked for has landed its own values replace the seed. Giving up
      // the wait does not: a slow fetch must not take the colour away.
      if (fetchLanded) linkSeedsRef.current.delete(key);
    }
    runPassSourceRef.current = "link-change";
    void runPassRef.current?.("assignments", null, keys);
  };
  useEffect(() => {
    const pending = linkPaintKeysRef.current;
    const seeds = linkSeedsRef.current;
    if (pending.size === 0 && seeds.size === 0) return;
    const data = queryResultDataRef.current ?? lastSuccessfulAttributeDataRef.current;
    const dataAt = attributeDataFetchedAt(data, queryResult.dataUpdatedAt ?? 0);
    const assigned = blueprintRef.current?.shapeRuleGroups ?? {};
    const ready = new Set<string>();
    for (const [key, requestedAt] of pending) {
      const hasGroups = (assigned[key]?.length ?? 0) > 0;
      const link = linkOverridesRef.current.get(key);
      const fresh =
        dataAt >= requestedAt && data?.propertyBindingsByShape?.[key] !== undefined && hasGroups;
      // Unlinked shapes have nothing to wait for but the groups going away.
      if (link === null ? !hasGroups : fresh) ready.add(key);
    }
    // A seed whose wait timed out is still painting; its fetch landing ends it.
    for (const [key, seed] of seeds) {
      const groupsHeld = (seed.ruleGroupIds ?? []).every((id) => assigned[key]?.includes(id));
      if (
        dataAt >= seed.requestedAt &&
        data?.propertyBindingsByShape?.[key] !== undefined &&
        groupsHeld
      ) {
        ready.add(key);
      }
    }
    if (ready.size === 0 || !runPassRef.current) return;
    for (const key of ready) pending.delete(key);
    paintLinkKeysRef.current(ready, true);
  }, [queryResult.data, queryResult.dataUpdatedAt, shapeRuleGroupsSig]);

  useEffect(() => {
    return () => {
      if (deferredFetchPassTimerRef.current !== undefined) {
        window.clearTimeout(deferredFetchPassTimerRef.current);
        deferredFetchPassTimerRef.current = undefined;
      }
    };
  }, []);

  refetchRuleEvalRef.current = queryResult.refetch;

  useEffect(() => {
    unmountedRef.current = false;
    return () => {
      unmountedRef.current = true;
      window.clearTimeout(incompleteRetryTimerRef.current);
      incompleteRetryTimerRef.current = undefined;
      window.clearTimeout(selfHealTimerRef.current);
      selfHealTimerRef.current = undefined;
      ruleValueStatusSigRef.current = "";
      setRuleValueStatus({});
    };
  }, [setRuleValueStatus]);

  useEffect(() => {
    let timer: number | undefined;
    const linkPaintTimers = new Set<number>();
    const hydratedKeys = new Set<string>();
    const linkChangedKeys = new Set<string>();
    const handleStageHydrated = (event: Event) => {
      const detail = (event as CustomEvent<RuleEvalStageHydratedDetail | undefined>).detail;
      for (const key of detail?.shapeKeys ?? []) {
        hydratedKeys.add(key);
        // Anything else touching the shape (undo, redo, load) supersedes an earlier link override.
        linkOverridesRef.current.delete(key);
        dropLinkSeedRef.current(key);
      }
      const seededKeys = new Set<string>();
      const seedData = queryResultDataRef.current ?? lastSuccessfulAttributeDataRef.current;
      for (const [key, link] of Object.entries(detail?.linkChanges ?? {})) {
        linkChangedKeys.add(key);
        linkOverridesRef.current.set(key, link);
        // Unlink or relink: the previous link's seed (and its donor ref) is over.
        dropLinkSeedRef.current(key);
        const requestedAt = Date.now();
        linkPaintKeysRef.current.set(key, requestedAt);
        // A link to an asset another shape already uses paints from that shape's values now;
        // the fetch below only confirms them.
        const seed = seedBindingsFromSameResource({
          shapeKey: key,
          link,
          data: seedData,
          linkedRefs: shapeLinkedRefByShapeKeyRef.current,
          requiredProperties:
            link?.resourceType === "asset"
              ? requiredAssetBindingProperties(
                  blueprintRef.current,
                  link.externalId,
                  bindingViewKindsRef.current
                )
              : null,
        });
        if (seed) {
          linkSeedsRef.current.set(key, {
            ...seed,
            requestedAt,
            ruleGroupIds: detail?.ruleGroupsByShape?.[key],
          });
          seededKeys.add(key);
        }
        const paintTimer = window.setTimeout(() => {
          linkPaintTimers.delete(paintTimer);
          if (linkPaintKeysRef.current.get(key) === requestedAt) {
            paintLinkKeysRef.current(new Set([key]), false);
          }
        }, LINK_PAINT_MAX_WAIT_MS);
        linkPaintTimers.add(paintTimer);
        // A link change is a new reason to fetch for this shape, even if it was fetched before.
        hydratedRefetchedKeysRef.current.delete(key);
      }
      if (seededKeys.size > 0 && runPassRef.current && seedData) {
        runPassSourceRef.current = "link-change";
        void runPassRef.current("assignments", null, seededKeys);
      }
      if (timer !== undefined) {
        window.clearTimeout(timer);
      }
      timer = window.setTimeout(() => {
        timer = undefined;
        const keys = [...hydratedKeys];
        const linkChanged = [...linkChangedKeys];
        hydratedKeys.clear();
        linkChangedKeys.clear();
        const data = queryResultDataRef.current ?? lastSuccessfulAttributeDataRef.current;
        if (runPassRef.current && data) {
          runPassSourceRef.current = "stage-hydrated";
          void runPassRef.current("assignments", null);
        }
        const unresolved = unresolvedHydratedShapeKeys(
          keys,
          blueprintRef.current?.shapeRuleGroups,
          data,
          hydratedRefetchedKeysRef.current,
          linkedKeysWithOverrides(blueprintRef.current)
        );
        // A changed link (link, unlink, relink) always refetches from the live canvas links.
        const toRefetch = new Set([...unresolved, ...linkChanged]);
        if (data && toRefetch.size > 0) {
          for (const key of unresolved) hydratedRefetchedKeysRef.current.add(key);
          forceRuleEvalFetchRef.current = true;
          void refetchRuleEvalRef.current();
        }
      }, 150);
    };

    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, handleStageHydrated);
    return () => {
      if (timer !== undefined) {
        window.clearTimeout(timer);
      }
      // A link's fallback paint must not run on a page that has gone (it would publish this
      // blueprint's rule results into the next one's).
      for (const paintTimer of linkPaintTimers) window.clearTimeout(paintTimer);
      linkPaintTimers.clear();
      document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, handleStageHydrated);
    };
  }, []);

  // Schedule a cached rule-state pass without waiting for this hook to re-render (B1: the Recoil
  // cascade can block ruleEnabledSig effect for seconds on large blueprints).
  const scheduleRuleStatePassRef = useRef<
    (newSig: string, bp?: BlueprintDefinition, source?: string) => void
  >(() => {});
  scheduleRuleStatePassRef.current = (newSig, bp, source = "unknown") => {
    if (bp) {
      pendingStructuralBlueprintRef.current = bp;
      pendingStructuralBaseSrgRef.current = recoilBlueprintRef.current?.shapeRuleGroups;
      blueprintRef.current = bp;
    }
    if (!queryResultDataRef.current) return;
    if (lastProcessedRuleEnabledSigRef.current === null) return;

    const bindingsKey = buildRuleBindingsKey(bp?.ruleGroups ?? blueprintRef.current?.ruleGroups);
    const bindingsChangedOnPersist =
      source === "persist" &&
      lastProcessedBindingsKeyRef.current !== null &&
      bindingsKey !== lastProcessedBindingsKeyRef.current;

    const isUserToggle = source === "persist-toggle";
    if (
      newSig === lastProcessedRuleEnabledSigRef.current &&
      !bindingsChangedOnPersist &&
      !isUserToggle
    ) {
      return;
    }

    const prevSig = lastProcessedRuleEnabledSigRef.current;
    const capturedNewSig = newSig;
    const affectedGroupIds = computeAffectedGroupIds(prevSig, capturedNewSig, blueprintRef.current);

    // New groups need a fresh CDF fetch — skip cached pass. Eager-fetch with the persist()
    // blueprint so eval starts before the Recoil cascade updates ruleEvaluationQueryKey.
    if (hasNewRuleGroupsInSig(prevSig, capturedNewSig)) {
      log.debug("Rule eval new rule groups — skipping cached pass, eager fetch");
      lastProcessedRuleEnabledSigRef.current = capturedNewSig;
      if (bp) {
        const eagerKey = buildRuleEvaluationQueryKey(bp, appDmConfig);
        void queryClient
          .fetchQuery({
            queryKey: eagerKey,
            queryFn: () => queryFnBodyRef.current(),
            staleTime: 0,
          })
          .then((data) => {
            if (!data) return;
            queryResultDataRef.current = data;
            const dataAt = queryClient.getQueryState(eagerKey)?.dataUpdatedAt ?? Date.now();
            lastProcessedDataUpdatedAtRef.current = dataAt;
            lastProcessedSrgSigRef.current = shapeRuleGroupsSignature(bp.shapeRuleGroups);
            lastProcessedBindingsKeyRef.current = buildRuleBindingsKey(bp.ruleGroups);
            if (runPassRef.current) {
              runPassSourceRef.current = "eager-new-group";
              setOverlayRulesEpoch((n) => n + 1);
              void runPassRef.current("fetch", null);
            }
          });
      }
      return;
    }

    const fireCachedPass = (immediate: boolean) => {
      const performanceNow = performance.now();
      window.clearTimeout(ruleStateEvalTimerRef.current);
      ruleStateEvalTimerRef.current = undefined;
      lastProcessedRuleEnabledSigRef.current = capturedNewSig;
      lastCachedRuleStatePassAtRef.current = performanceNow;
      setOverlayRulesEpoch((n) => n + 1);
      const requestedAt = lastEvalRequestedAtRef?.current ?? 0;
      const lagMs = requestedAt > 0 ? (performanceNow - requestedAt).toFixed(0) : "—";
      log.debug(`Rule eval rule-state pass (cached data) — request→pass: ${lagMs}ms`);
      runPassSourceRef.current = immediate ? "ruleState-immediate" : "ruleState-timer";
      runPassRef.current?.("fetch", affectedGroupIds);
    };

    // persist fires before the Recoil re-render cascade; setTimeout(100) would not run until
    // the main thread unblocks (~5s on large blueprints). Run synchronously while runPass exists.
    if (source === "persist" || source === "persist-toggle") {
      if (runPassRef.current) {
        fireCachedPass(true);
      } else {
        queueMicrotask(() => {
          if (newSig === lastProcessedRuleEnabledSigRef.current) return;
          fireCachedPass(true);
        });
      }
      return;
    }

    ruleStateEvalTimerRef.current = window.setTimeout(() => {
      fireCachedPass(false);
    }, 100);
  };

  useEffect(() => {
    const handler = (e: Event) => {
      const detail = (e as CustomEvent<ScheduleRuleStateEvalDetail>).detail;
      if (!detail?.sig) return;
      scheduleRuleStatePassRef.current(
        detail.sig,
        detail.blueprint,
        detail.source ?? "persist-event"
      );
    };
    document.addEventListener(SCHEDULE_RULE_STATE_EVAL_EVENT, handler);
    return () => document.removeEventListener(SCHEDULE_RULE_STATE_EVAL_EVENT, handler);
  }, []);

  // Fallback when rule state changes via paths that do not go through RuleGroupsDrawer.persist.
  useEffect(() => {
    const pending = pendingRuleGraphSnapshotRef.current;
    if (pending && blueprint) {
      const pendingSig = computeRuleEnabledSig(pending.ruleGroups, pending.ruleBundles);
      if (pendingSig !== ruleEnabledSig) return;
    }
    const sigChanged = ruleEnabledSig !== lastProcessedRuleEnabledSigRef.current;
    if (!sigChanged) return;
    scheduleRuleStatePassRef.current(ruleEnabledSig, blueprint, "ruleState-effect");
  }, [ruleEnabledSig, blueprint]);

  return {
    ...queryResult,
    relationCacheEpoch,
    overlayRulesEpoch,
    relationDataCacheRef,
    relationDataByDedupeRef,
    shapeLinkedRefByShapeKeyRef,
  };
};
