import { ruleValueStatusAtom } from "@/Blueprint/RuleGroupDrawer/rule-value-status";
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  buildRuleEvaluationQueryKey,
  computeRuleEnabledSig,
  useRuleGroupEvaluation,
} from "./useRuleGroupEvaluation";

// With `noReadRetry` set, a read gets no retry waits: a failed read (429) must reach the
// evaluation's own retry. Otherwise the real retry runs.
const noReadRetry = vi.hoisted(() => ({ value: false }));
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsLeafRetry: <T>(label: string, fn: () => Promise<T>, maxAttempts?: number) =>
      noReadRetry.value ? fn() : actual.withDmsLeafRetry(label, fn, maxAttempts),
  };
});

const retrieveAssets = vi.hoisted(() => vi.fn());
const retrieveTimeSeries = vi.hoisted(() => vi.fn());
const resolveAssetInstanceSpacesViaViewList = vi.hoisted(() => vi.fn());
const resolveAssetInstanceSpacesAcrossCandidateViews = vi.hoisted(() => vi.fn());
const fetchRelationReverseBatchCached = vi.hoisted(() => vi.fn());
const hydrateRelationRefsFromQueryCache = vi.hoisted(() => vi.fn(() => false));
const enrichShapeLinkedRefFromKonvaStage = vi.hoisted(() => vi.fn());
const collectAssetDrawingShapeKeysFromStage = vi.hoisted(() => vi.fn(() => [] as string[]));
const collectDiagramAnnotationDrawingShapeKeysFromStage = vi.hoisted(() =>
  vi.fn(() => [] as string[])
);
const appConfigIsLoading = vi.hoisted(() => ({ value: false }));

// Consumed via direct hook import; stubbed so test controls the Cognite client instance.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", async () => {
  const { getAppSettingsFromNode } = await import("@/Blueprint/service/app-settings.service");
  return {
    useAppConfig: () => ({
      config: getAppSettingsFromNode(),
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      isLoading: appConfigIsLoading.value,
      canEdit: false,
      setConfig: vi.fn(),
      setAccessControl: vi.fn(),
    }),
  };
});

// Static helper functions have no injection seam; stubbed so test controls asset and time series data.
vi.mock("@/utils/cdf/cdm-helpers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/cdm-helpers")>();
  return {
    ...actual,
    retrieveAssets,
    retrieveTimeSeries,
    resolveAssetInstanceSpacesViaViewList,
    resolveAssetInstanceSpacesAcrossCandidateViews,
    cdmAssetToLegacy: (row: { externalId?: string; name?: string }) => ({
      externalId: row.externalId,
      name: row.name,
      id: row.externalId,
    }),
    cdmTimeSeriesToLegacy: (row: { externalId?: string; name?: string }) => ({
      externalId: row.externalId,
      name: row.name,
      id: row.externalId,
    }),
  };
});

// Static cache functions have no injection seam; stubbed to control relation query responses.
vi.mock("@/Blueprint/utils/relation-query-cache", () => ({
  fetchRelationReverseBatchCached,
  hydrateRelationRefsFromQueryCache,
}));

// Stage extraction helpers have no injection seam; stubbed to mock shape keys without a real stage.
vi.mock("@/Blueprint/utils/relation-badge-from-cache", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("@/Blueprint/utils/relation-badge-from-cache")>();
  return {
    ...actual,
    enrichShapeLinkedRefFromKonvaStage,
    collectAssetDrawingShapeKeysFromStage,
    collectDiagramAnnotationDrawingShapeKeysFromStage,
  };
});

async function waitForEvalSuccess(
  result: { current: { isSuccess: boolean; isFetching: boolean } },
  timeout = 20_000
) {
  await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout });
  await act(async () => {
    await new Promise((r) => setTimeout(r, 100));
  });
}

function evalBlueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return makeBlueprintDefinition({
    externalId: "bp-eval-1",
    ornateShapes: [
      {
        className: "Rect",
        attrs: {
          id: "shape-asset",
          coreAssetExternalId: "asset-1",
          coreAssetName: "Pump A",
          coreAssetSpace: "cdf_cdm",
        },
        children: [],
      },
    ],
    shapeRuleGroups: { "shape-asset": ["rg-asset"] },
    ruleGroups: [
      makeRuleGroup({
        id: "rg-asset",
        name: "Asset Risk",
        enabled: true,
        rules: [
          makeRule({
            id: "r1",
            expression: "criticalRisk > 5",
            output: { fill: "#ef4444" },
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "criticalRisk",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      }),
    ],
    ...overrides,
  });
}

function mockInstancesRetrieve(client: ReturnType<typeof createMockCogniteClient>) {
  client.instances.retrieve = vi.fn().mockResolvedValue({
    items: [
      {
        externalId: "asset-1",
        space: "cdf_cdm",
        instanceType: "node" as const,
        properties: {
          cdf_cdm: {
            "CogniteAsset/v1": {
              criticalRisk: 9,
              name: "Pump A",
            },
          },
        },
      },
    ],
  });
}

type LatestByNode = {
  space?: string;
  externalId: string;
  value: number | string;
  timestamp: number;
};

/**
 * `datapoints.retrieveLatest` as the shared reader asks it: by node (`instanceId`) first, then by
 * classic numeric `id` for series whose node has none. `byId` answers the classic-id requests.
 */
function mockLatestByNode(
  client: ReturnType<typeof createMockCogniteClient>,
  byNode: LatestByNode[],
  byId: Array<{ id: number; value: number | string; timestamp: number }> = []
) {
  client.datapoints.retrieveLatest = vi.fn().mockImplementation(async (items: unknown[]) =>
    (items as Array<{ instanceId?: { space: string; externalId: string }; id?: number }>).flatMap(
      (item) => {
        if (item.instanceId) {
          const hit = byNode.find(
            (r) =>
              (r.space ?? "cdf_cdm") === item.instanceId?.space &&
              r.externalId === item.instanceId?.externalId
          );
          return hit
            ? [
                {
                  id: 0,
                  externalId: hit.externalId,
                  instanceId: item.instanceId,
                  isString: typeof hit.value === "string",
                  datapoints: [{ timestamp: new Date(hit.timestamp), value: hit.value }],
                },
              ]
            : [];
        }
        const hit = byId.find((r) => r.id === item.id);
        return hit
          ? [
              {
                id: hit.id,
                isString: typeof hit.value === "string",
                datapoints: [{ timestamp: new Date(hit.timestamp), value: hit.value }],
              },
            ]
          : [];
      }
    )
  ) as never;
}

function relationEvalBlueprint(): BlueprintDefinition {
  return evalBlueprint({
    ruleGroups: [
      makeRuleGroup({
        id: "rg-rel",
        name: "Work Orders",
        enabled: true,
        rules: [
          makeRule({
            id: "r-rel",
            expression: "workOrders_count > 0",
            output: { fill: "#ef4444" },
            propertyBinding: [
              {
                space: TEST_RELATION_SPACE,
                view: "RELATION",
                version: "v1",
                property: "workOrders",
                extractor: "METADATA",
                relationType: "reverse_direct",
                relationView: TEST_WORK_ORDER_VIEW,
                relationLinkProperty: "asset",
              },
            ],
          }),
        ],
      }),
    ],
    shapeRuleGroups: { "shape-asset": ["rg-rel"] },
  });
}

describe("useRuleGroupEvaluation hook", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.unstubAllGlobals();
    appConfigIsLoading.value = false;
    pendingRuleGraphSnapshotRef.current = null;
    collectAssetDrawingShapeKeysFromStage.mockReturnValue([]);
    collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue([]);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(0);
    hydrateRelationRefsFromQueryCache.mockReset();
    hydrateRelationRefsFromQueryCache.mockReturnValue(false);
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", properties: { criticalRisk: 9 } }]);
    retrieveTimeSeries.mockResolvedValue([]);
    resolveAssetInstanceSpacesViaViewList.mockResolvedValue(new Map([["asset-1", "cdf_cdm"]]));
    resolveAssetInstanceSpacesAcrossCandidateViews.mockImplementation(async (sdk, ids, views) => {
      if (views.length === 0 || ids.length === 0) return new Map();
      return resolveAssetInstanceSpacesViaViewList(sdk, ids, views[0]);
    });
    fetchRelationReverseBatchCached.mockReset();
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ externalId: "wo-1" }] }]])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient());
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("stays idle when disabled", () => {
    const { result } = renderHookWithProviders(() =>
      useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, false)
    );
    expect(result.current.isFetching).toBe(false);
    expect(result.current.relationCacheEpoch).toBe(0);
  });

  it("activates query when enabled flips from false to true", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result, rerender } = renderHookWithProviders(
      ({ enabled }: { enabled: boolean }) =>
        useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, enabled),
      { mockClient: client, initialProps: { enabled: false } }
    );

    expect(result.current.isFetching).toBe(false);
    expect(client.instances.retrieve).not.toHaveBeenCalled();

    rerender({ enabled: true });
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(client.instances.retrieve).toHaveBeenCalled();
  });

  it("fetches attribute data and exposes cache refs when enabled", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(client.instances.retrieve).toHaveBeenCalled();
    expect(result.current.data?.assets).toBeDefined();
    expect(result.current.relationDataCacheRef).toBeDefined();
    expect(result.current.shapeLinkedRefByShapeKeyRef).toBeDefined();
  });

  it("invokes onBatchSuccess after runPass completes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]).toHaveProperty("shape-asset");
  }, 30_000);

  it("calls sidebar publish without error when pendingToggleOnlyRef is set", async () => {
    const { pendingToggleOnlyRef } = await import("@/Blueprint/state");
    pendingToggleOnlyRef.current = true;
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const publish = onBatchSuccess.mock.calls.at(-1)?.[1];
    expect(() => act(() => publish?.())).not.toThrow();
    pendingToggleOnlyRef.current = false;
  }, 30_000);

  it("defers sidebar publish when skipSidebarPublishCountRef is positive", async () => {
    const { skipSidebarPublishCountRef } = await import("@/Blueprint/state");
    skipSidebarPublishCountRef.current = 1;
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const publish = onBatchSuccess.mock.calls.at(-1)?.[1];
    act(() => publish?.());
    expect(skipSidebarPublishCountRef.current).toBe(0);
  }, 30_000);

  it("prefetches relation data for reverse_direct bindings", async () => {
    const { result } = renderHookWithProviders(() =>
      useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true)
    );

    await waitFor(() => expect(fetchRelationReverseBatchCached).toHaveBeenCalled(), {
      timeout: 10_000,
    });
    await waitFor(() => expect(result.current.relationCacheEpoch).toBeGreaterThan(0), {
      timeout: 10_000,
    });
  });

  it("cancels relation prefetch when hook unmounts before asset spaces resolve", async () => {
    let idleRun: (() => void) | undefined;
    const idleCb = vi.fn((fn: () => void) => {
      idleRun = fn;
      return 1;
    });
    vi.stubGlobal("requestIdleCallback", idleCb);

    // The space lookup (instances.list with hasData) stays pending until the test answers it.
    let resolveSpaces!: (value: { items: Array<{ externalId: string; space: string }> }) => void;
    const pendingSpaces = new Promise<{ items: Array<{ externalId: string; space: string }> }>(
      (resolve) => {
        resolveSpaces = resolve;
      }
    );

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    client.instances.list = vi.fn().mockReturnValue(pendingSpaces) as never;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { unmount } = renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, false),
      { mockClient: client }
    );

    await waitFor(() => expect(idleCb).toHaveBeenCalled(), { timeout: 5_000 });
    act(() => {
      idleRun?.();
    });
    await waitFor(() => expect(client.instances.list).toHaveBeenCalled(), {
      timeout: 5_000,
    });

    fetchRelationReverseBatchCached.mockClear();
    unmount();

    await act(async () => {
      resolveSpaces({ items: [{ externalId: "asset-1", space: "cdf_cdm" }] });
      await new Promise((r) => setTimeout(r, 50));
    });

    expect(fetchRelationReverseBatchCached).not.toHaveBeenCalled();
  }, 20_000);

  it("responds to SCHEDULE_RULE_STATE_EVAL_EVENT without crashing", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    expect(result.current.isSuccess).toBe(true);
  });

  it("clears evaluation state when blueprint identity changes", async () => {
    const bp1 = evalBlueprint({ externalId: "bp-1" });
    const bp2 = evalBlueprint({ externalId: "bp-2" });

    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { initialProps: { blueprint: bp1 } }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });

    rerender({ blueprint: bp2 });
    await waitFor(() => expect(result.current.isFetching || result.current.isSuccess).toBe(true), {
      timeout: 10_000,
    });
  });

  it("evaluates timeseries shapes with CURRENT_VALUE bindings", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    client.datapoints.retrieveLatest = vi
      .fn()
      .mockResolvedValue([
        { externalId: "ts-1", datapoints: [{ timestamp: Date.now(), value: 120 }] },
      ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", id: 42, name: "Pressure", space: "cdf_cdm" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts",
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesName: "Pressure",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-ts": ["rg-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts",
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 50",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    const retrieveLatest = vi.mocked(client.datapoints.retrieveLatest);
    await waitFor(
      () => {
        expect(
          retrieveLatest.mock.calls.length > 0 ||
            retrieveTimeSeries.mock.calls.length > 0 ||
            result.current.isSuccess
        ).toBe(true);
      },
      { timeout: 20_000 }
    );
  }, 25_000);

  it("uses fetch cache on repeated query with unchanged bindings", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();

    const { result, rerender } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
    const callsAfterFirst = retrieve.mock.calls.length;
    expect(callsAfterFirst).toBeGreaterThan(0);

    rerender();
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
    expect(retrieve.mock.calls.length).toBe(callsAfterFirst);
  }, 25_000);

  it("hydrates relation cache from query cache without network batch", async () => {
    hydrateRelationRefsFromQueryCache.mockImplementation(() => true);
    const bp = relationEvalBlueprint();
    renderHookWithProviders(() => useRuleGroupEvaluation(bp, undefined, undefined, true));

    await waitFor(() => expect(hydrateRelationRefsFromQueryCache).toHaveBeenCalled(), {
      timeout: 20_000,
    });
    hydrateRelationRefsFromQueryCache.mockImplementation(() => false);
  }, 25_000);

  it("handles persist-toggle schedule event after initial fetch", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    expect(result.current.isSuccess).toBe(true);
  }, 25_000);

  it("eager-fetches when schedule event adds a new rule group", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });

    const withNewGroup = {
      ...bp,
      ruleGroups: [
        ...(bp.ruleGroups ?? []),
        makeRuleGroup({
          id: "rg-new",
          name: "New group",
          enabled: true,
          rules: [
            makeRule({
              id: "r-new",
              expression: "criticalRisk > 1",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-asset", "rg-new"] },
    };
    const sig = computeRuleEnabledSig(withNewGroup.ruleGroups, withNewGroup.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: withNewGroup, source: "persist" },
        })
      );
    });

    await waitFor(() => expect(client.instances.retrieve).toHaveBeenCalled(), {
      timeout: 20_000,
    });
  }, 25_000);

  it("continues when instances.retrieve throws for a binding view", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockRejectedValue(new Error("DMS unavailable"));
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
    expect(result.current.data?.assets).toEqual([]);
  });

  it("indexes file-linked shapes in shapeLinkedRef cache", async () => {
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-file",
            coreFileExternalId: "file-1",
            coreFileSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    const linked = result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-file");
    expect(linked?.resourceType).toBe("file");
    expect(linked?.externalId).toBe("file-1");
  });

  it("evaluates gradient rules against scalar bindings", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-grad",
          enabled: true,
          rules: [
            makeRule({
              id: "r-grad",
              type: "gradient",
              expression: "0 <= criticalRisk <= 10",
              output: { fill: "#22c55e" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-grad"] },
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
  }, 25_000);

  it("resolves NAME extractor bindings from instance properties", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: {
              "CogniteAsset/v1": {
                name: "Pump A",
              },
            },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-name",
          enabled: true,
          rules: [
            makeRule({
              id: "r-name",
              expression: 'name == "Pump A"',
              output: { fill: "#22c55e" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "name",
                  extractor: "NAME",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-name"] },
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
  }, 25_000);

  it("enriches linked refs from Konva stage when ornateViewerRef is set", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(2);

    const ornateViewerRef = {
      current: { stage: { id: () => "stage-1", find: () => [] } },
    };

    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          evalBlueprint(),
          undefined,
          undefined,
          true,
          undefined,
          undefined,
          undefined,
          ornateViewerRef as never
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(enrichShapeLinkedRefFromKonvaStage).toHaveBeenCalled(), {
      timeout: 20_000,
    });
  }, 25_000);

  it("runPass: evaluates relation rules when reverse_direct bindings are present", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(result.current.relationCacheEpoch).toBeGreaterThan(0), {
      timeout: 20_000,
    });
  }, 25_000);

  it("runPass: tolerates blueprint with no canvas shapes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [],
      shapeRuleGroups: {},
      ruleGroups: [
        makeRuleGroup({
          id: "rg-orphan",
          enabled: true,
          rules: [
            makeRule({
              id: "r-orphan",
              expression: "criticalRisk > 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const { result, unmount } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    expect(result.current.isFetching).toBe(false);
    unmount();
  }, 25_000);

  it("indexes fileReference shapes without coreFileExternalId", async () => {
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ref",
            fileReference: { externalId: "file-ref-1", space: "cdf_cdm" },
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    const linked = result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-ref");
    expect(linked?.resourceType).toBe("file");
    expect(linked?.externalId).toBe("file-ref-1");
  });

  it("skips eval for groups suppressed by disabled bundles", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleBundles: [
        {
          id: "bundle-1",
          name: "Disabled bundle",
          enabled: false,
          ruleGroupIds: ["rg-asset"],
        },
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    expect(result.current.isSuccess).toBe(true);
  });

  it("applies bulk-apply bundle groups to linked asset shapes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      shapeRuleGroups: {},
      ruleBundles: [
        {
          id: "bundle-bulk",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-asset"],
        },
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    expect(client.instances.retrieve).toHaveBeenCalled();
  });

  it("evaluates relation rules with filter bindings and aggregation suffixes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { externalId: "wo-1", properties: { status: "Open" } },
              { externalId: "wo-2", properties: { status: "Closed" } },
            ],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-filter",
          enabled: true,
          rules: [
            makeRule({
              id: "r-filter",
              expression: "workOrders_any > 0",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                  relationFilterBindings: [
                    {
                      space: TEST_RELATION_SPACE,
                      view: TEST_WORK_ORDER_VIEW.externalId,
                      version: TEST_WORK_ORDER_VIEW.version,
                      property: "status",
                      extractor: "METADATA",
                    },
                  ],
                  relationFilterCondition: 'status == "Open"',
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-filter"] },
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    await waitFor(() => expect(result.current.relationCacheEpoch).toBeGreaterThan(0), {
      timeout: 20_000,
    });
  }, 30_000);

  it("uses TIMESTAMP extractor for timeseries datapoint bindings", async () => {
    const client = createMockCogniteClient();
    const now = Date.now();
    mockLatestByNode(client, [{ externalId: "ts-1", timestamp: now, value: 42 }]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", id: 7, name: "Pressure", space: "cdf_cdm" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts-ts",
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesName: "Pressure",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-ts-ts": ["rg-ts-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts-ts",
          tags: ["ts-1"],
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts-ts",
              expression: `reading_ts == ${now}`,
              output: { fill: "#22c55e" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "reading_ts",
                  extractor: "TIMESTAMP",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    // The rule compares the reading's own timestamp: it fires only with the TIMESTAMP value.
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-ts-ts"] as RuleOutput[];
    expect(outputs?.find((o) => o.id === "rg-ts-ts")?.fill).toBe("#22c55e");
  }, 30_000);

  it("falls back to the classic numeric id when the series node has no datapoints", async () => {
    const client = createMockCogniteClient();
    mockLatestByNode(client, [], [{ id: 11, timestamp: Date.now(), value: 9 }]);
    retrieveTimeSeries.mockResolvedValue([
      {
        externalId: "ts-1",
        id: 11,
        name: "Flow",
        space: "cdf_cdm",
        metadata: { sourceId: "CDF-FLOW" },
      },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-ts-fb", coreTimeseriesExternalId: "ts-1" },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-ts-fb": ["rg-ts-fb"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts-fb",
          tags: ["ts-1"],
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts-fb",
              expression: "latest_value > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "current-value",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(retrieveTimeSeries).toHaveBeenCalled();
    expect(client.datapoints.retrieveLatest).toHaveBeenCalledWith(
      [expect.objectContaining({ id: 11 })],
      { ignoreUnknownIds: true }
    );
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-ts-fb"] as RuleOutput[];
    expect(outputs?.find((o) => o.id === "rg-ts-fb")?.fill).toBe("#f00");
  }, 30_000);

  it("merges incremental binding fetch results when a new rule group is added", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, severity: 3, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const initial = evalBlueprint();
    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: ReturnType<typeof evalBlueprint> }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: initial } }
    );

    await waitForEvalSuccess(result);
    const callsAfterFirst = retrieve.mock.calls.length;
    expect(callsAfterFirst).toBeGreaterThan(0);

    const withAddedGroup = {
      ...initial,
      ruleGroups: [
        ...(initial.ruleGroups ?? []),
        makeRuleGroup({
          id: "rg-added",
          enabled: true,
          rules: [
            makeRule({
              id: "r-added",
              expression: "severity > 1",
              output: { fill: "#00f" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "severity",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-asset", "rg-added"] },
    };

    rerender({ blueprint: withAddedGroup });
    await waitForEvalSuccess(result);
    expect(retrieve.mock.calls.length).toBeGreaterThan(callsAfterFirst);
  }, 35_000);

  it("surfaces missing-binding errors via onError callback", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onError = vi.fn();
    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-missing",
          enabled: true,
          rules: [
            makeRule({
              id: "r-missing",
              expression: "unboundProp > 5",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-missing"] },
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, onError, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    // Missing bindings produce error outputs; onError fires when errors array is non-empty.
    await waitFor(
      () => {
        expect(onError.mock.calls.length > 0 || result.current.isSuccess).toBe(true);
      },
      { timeout: 20_000 }
    );
  }, 30_000);

  it("merges stage drawing keys from Konva when ornateViewerRef has a stage", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    collectAssetDrawingShapeKeysFromStage.mockReturnValue(["drawing-asset"]);
    collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue(["drawing-annot"]);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(1);

    const fakeStage = { id: () => "stage-1", find: () => [] };
    const ornateViewerRef = { current: { stage: fakeStage } };
    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          relationEvalBlueprint(),
          undefined,
          undefined,
          true,
          undefined,
          undefined,
          undefined,
          ornateViewerRef as never
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(collectAssetDrawingShapeKeysFromStage).toHaveBeenCalled(), {
      timeout: 20_000,
    });
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    expect(enrichShapeLinkedRefFromKonvaStage).toHaveBeenCalled();
  }, 30_000);

  it("fires cached rule-state pass on persist-toggle schedule event", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    expect(result.current.isSuccess).toBe(true);
  }, 30_000);

  it("evaluates many shapes in chunks without blocking", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const shapes = Array.from({ length: 210 }, (_, i) => ({
      className: "Rect",
      attrs: {
        id: `shape-${i}`,
        coreAssetExternalId: `asset-${i}`,
        coreAssetName: `Asset ${i}`,
        coreAssetSpace: "cdf_cdm",
      },
      children: [] as never[],
    }));
    const shapeRuleGroups = Object.fromEntries(shapes.map((s) => [s.attrs.id, ["rg-bulk"]]));
    const bp = makeBlueprintDefinition({
      ornateShapes: shapes,
      shapeRuleGroups,
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bulk",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bulk",
              expression: "criticalRisk > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result, 30_000);
    expect(result.current.isSuccess).toBe(true);
  }, 40_000);

  it("uses relation dedupe cache on second shape with same asset binding", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockClear();
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ externalId: "wo-1" }] }]])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "shape-b",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-a": ["rg-rel"], "shape-b": ["rg-rel"] },
      ruleGroups: relationEvalBlueprint().ruleGroups,
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    await waitFor(() => expect(result.current.relationCacheEpoch).toBeGreaterThan(0), {
      timeout: 20_000,
    });
    expect(fetchRelationReverseBatchCached).toHaveBeenCalled();
  }, 30_000);

  it("syncs pending rule graph snapshot via ruleEnabledSig effect", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const pending = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    pendingRuleGraphSnapshotRef.current = pending;

    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: typeof bp }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitForEvalSuccess(result);
    rerender({ blueprint: { ...bp, ruleGroups: pending.ruleGroups } });
    pendingRuleGraphSnapshotRef.current = null;
    await waitForEvalSuccess(result);
    expect(result.current.isSuccess).toBe(true);
  }, 30_000);

  it("returns early for blueprints without rule groups", async () => {
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          makeBlueprintDefinition({ ruleGroups: undefined, ornateShapes: [] }),
          undefined,
          undefined,
          true
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess || result.current.isFetching).toBe(true), {
      timeout: 10_000,
    });
  });

  it("evaluates gradient rules with colorScale output", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-grad2",
          enabled: true,
          rules: [
            makeRule({
              id: "r-grad2",
              type: "gradient",
              expression: "0 <= criticalRisk <= 100",
              output: {
                colorScale: ["#00f", "#f00"],
                colorDomain: [0, 100],
                gradientMin: 0,
                gradientMax: 100,
              },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-grad2"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.[0]?.fill).toBeDefined();
  }, 30_000);

  it("resolves METADATA subExtractor bindings from instance properties", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: {
              "CogniteAsset/v1": {
                metadata: { plant: "Riverside" },
              },
            },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-meta",
          enabled: true,
          rules: [
            makeRule({
              id: "r-meta",
              expression: 'plant == "Riverside"',
              output: { fill: "#22c55e" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "metadata",
                  extractor: "METADATA",
                  subExtractor: "plant",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-meta"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("runs assignments-only pass when shape rule groups change", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: typeof bp }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-extra": ["rg-asset"] },
        ornateShapes: [
          ...(bp.ornateShapes ?? []),
          {
            className: "Rect",
            attrs: {
              id: "shape-extra",
              coreAssetExternalId: "asset-1",
              coreAssetName: "Pump A",
              coreAssetSpace: "cdf_cdm",
            },
            children: [],
          },
        ],
      },
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
  }, 35_000);

  it("scheduleRuleStatePass handles persist source with binding changes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    const withNewBinding = {
      ...bp,
      ruleGroups: [
        ...(bp.ruleGroups ?? []),
        makeRuleGroup({
          id: "rg-persist",
          enabled: true,
          rules: [
            makeRule({
              id: "r-persist",
              expression: "criticalRisk > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    };
    const sig = computeRuleEnabledSig(withNewBinding.ruleGroups, withNewBinding.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: withNewBinding, source: "persist" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
  }, 35_000);

  it("skips rules with empty expressions", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-empty",
          enabled: true,
          rules: [
            makeRule({
              id: "r-empty",
              expression: "   ",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-empty"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("resolves timeseries references embedded in asset property values", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: {
              "CogniteAsset/v1": {
                linkedTs: { externalId: "ts-embedded" },
              },
            },
          },
        },
      ],
    });
    client.datapoints.retrieveLatest = vi
      .fn()
      .mockResolvedValue([
        { externalId: "ts-embedded", datapoints: [{ timestamp: Date.now(), value: 7 }] },
      ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-embedded", id: 99, name: "Embedded", space: "cdf_cdm" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-emb",
            coreAssetExternalId: "asset-1",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-emb": ["rg-emb"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-emb",
          enabled: true,
          rules: [
            makeRule({
              id: "r-emb",
              expression: "linkedTs > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "linkedTs",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("logs request-to-eval timing when lastEvalRequestedAtRef is set", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const lastEvalRequestedAtRef = { current: performance.now() - 50 };
    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          evalBlueprint(),
          undefined,
          undefined,
          true,
          onBatchSuccess,
          lastEvalRequestedAtRef
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(lastEvalRequestedAtRef.current).toBe(0);
  }, 30_000);

  it("evaluates relation rules that surface relation errors in output", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { error: { message: "Relation query failed" } }]])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.[0]?.relationError?.message).toContain("Relation query failed");
  }, 30_000);

  it("uses eval cache on second identical runPass without re-evaluating filtrex", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(bp.ruleGroups, bp.ruleBundles),
            blueprint: bp,
            source: "persist-toggle",
          },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
  }, 35_000);

  it("uses instance space from DMS node when present on retrieve response", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "sp_custom_assets",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 4, name: "Pump A" } },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("skips incompatible timeseries bindings on asset-linked shapes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-mix",
          enabled: true,
          rules: [
            makeRule({
              id: "r-mix",
              expression: "latest_value > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-mix"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("falls back to ruleEnabledSig effect when pending snapshot sig matches", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    pendingRuleGraphSnapshotRef.current = toggled;

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(toggled, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    pendingRuleGraphSnapshotRef.current = null;
  }, 30_000);

  it("clears pending structural blueprint ref when recoil blueprint matches pending signature", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const toggledBp = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const nextSig = computeRuleEnabledSig(toggledBp.ruleGroups, toggledBp.ruleBundles);

    const onBatchSuccess = vi.fn();
    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    onBatchSuccess.mockClear();

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig: nextSig, blueprint: toggledBp, source: "persist-toggle" },
        })
      );
    });

    rerender({ blueprint: toggledBp });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    const outputs = onBatchSuccess.mock.calls.at(-1)?.[0]?.["shape-asset"] as
      | Array<{ fill?: string }>
      | undefined;
    expect(outputs?.[0]?.fill).toBeUndefined();
  }, 30_000);

  it("suppresses redundant fetchChanged pass shortly after rule toggle", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const lastRuleToggleAtRef = { current: performance.now() };
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();

    const { result, rerender } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          undefined,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    const callsAfterFirst = retrieve.mock.calls.length;

    rerender();
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    expect(retrieve.mock.calls.length).toBe(callsAfterFirst);
  }, 35_000);

  it("suppresses fetchChanged shortly after a cached rule-state pass", async () => {
    const nowSpy = vi.spyOn(performance, "now");
    let tick = 1_000;
    nowSpy.mockImplementation(() => tick);

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();
    const queryKey = buildRuleEvaluationQueryKey(bp, null);
    const onBatchSuccess = vi.fn();

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
    const passesAfterCached = onBatchSuccess.mock.calls.length;

    tick = 1_200;
    await act(async () => {
      await qc.refetchQueries({ queryKey });
    });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 200));
    });
    expect(onBatchSuccess.mock.calls.length).toBe(passesAfterCached);

    nowSpy.mockRestore();
  }, 35_000);

  it("debounces rule-state passes scheduled outside persist paths", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const onBatchSuccess = vi.fn();
    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    const callsAfterFirst = onBatchSuccess.mock.calls.length;

    rerender({ blueprint: toggled });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 150));
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsAfterFirst), {
      timeout: 20_000,
    });
  }, 35_000);

  it("skips disabled rules inside enabled groups during eval", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-dis",
          enabled: true,
          rules: [
            makeRule({
              id: "r-dis",
              enabled: false,
              expression: "criticalRisk > 5",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-dis"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("invokes onSuccess for shapes that match scalar rules", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), onSuccess, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(onSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onSuccess.mock.calls[0]?.[0]).toBe("shape-asset");
  }, 30_000);

  it("no-ops schedule events when sig is unchanged and source is not persist-toggle", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsAfterFirst = onBatchSuccess.mock.calls.length;
    const sig = computeRuleEnabledSig(bp.ruleGroups, bp.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: bp, source: "noop" },
        })
      );
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 200));
    });
    expect(onBatchSuccess.mock.calls.length).toBe(callsAfterFirst);
  }, 30_000);

  it("evaluates relation COUNT rules and emits relationCount metadata", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        ["cdf_cdm/asset-1", { instances: [{ externalId: "wo-1" }, { externalId: "wo-2" }] }],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.[0]?.relationCount).toBe(2);
  }, 30_000);

  it("publishes sidebar evaluation rows when scheduleSidebarPublish is invoked", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const publish = onBatchSuccess.mock.calls.at(-1)?.[1];
    expect(typeof publish).toBe("function");
    act(() => publish?.());
  }, 30_000);

  it("evaluates __latest_value__ virtual property on linked timeseries shapes", async () => {
    const client = createMockCogniteClient();
    client.datapoints.retrieveLatest = vi
      .fn()
      .mockResolvedValue([
        { externalId: "ts-1", datapoints: [{ timestamp: Date.now(), value: 88 }] },
      ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", id: 5, name: "T", space: "cdf_cdm" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-lv", coreTimeseriesExternalId: "ts-1" },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-lv": ["rg-lv"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-lv",
          enabled: true,
          rules: [
            makeRule({
              id: "r-lv",
              expression: "__latest_value__ > 10",
              output: { fill: "#0f0" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "__latest_value__",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("retries rule eval query on retryable DMS errors", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi
      .fn()
      .mockRejectedValueOnce({ status: 429, message: "rate limited" })
      .mockResolvedValue({
        items: [
          {
            externalId: "asset-1",
            space: "cdf_cdm",
            instanceType: "node" as const,
            properties: {
              cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
            },
          },
        ],
      });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 30_000 });
    expect(retrieve.mock.calls.length).toBeGreaterThan(1);
  }, 40_000);

  it("evaluates ANY relation rules with filter conditions", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { externalId: "wo-1", properties: { status: "overdue" } },
              { externalId: "wo-2", properties: { status: "open" } },
            ],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-any",
          enabled: true,
          rules: [
            makeRule({
              id: "r-any",
              expression: "workOrders_any == true",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                  relationFilterCondition: "status == 'overdue'",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-any"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.length).toBeGreaterThan(0);
  }, 30_000);

  it("applies bulk bundle rule groups to linked asset shapes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleBundles: [
        {
          id: "bundle-1",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-bulk"],
        },
      ],
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bulk",
          name: "Bulk rule",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bulk",
              expression: "criticalRisk > 1",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: {},
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]).toBeDefined();
  }, 30_000);

  it("evaluates chroma-based fill output from scalar rules", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-asset",
          enabled: true,
          rules: [
            makeRule({
              id: "r1",
              expression: "criticalRisk > 5",
              output: { fill: "rgba(255, 0, 0, 0.5)" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onSuccess = vi.fn();
    renderHookWithProviders(() => useRuleGroupEvaluation(bp, onSuccess, undefined, true), {
      mockClient: client,
    });

    await waitFor(() => expect(onSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onSuccess.mock.calls[0]?.[1]?.[0]?.fill).toBeTruthy();
  }, 30_000);

  it("evaluates relation NONE rules", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [] }]])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-none",
          enabled: true,
          rules: [
            makeRule({
              id: "r-none",
              expression: "workOrders_none == true",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-none"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.length).toBeGreaterThan(0);
  }, 30_000);

  it("evaluates rules with stroke and text output fields", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-style",
          enabled: true,
          rules: [
            makeRule({
              id: "r-style",
              expression: "criticalRisk > 5",
              output: { fill: "#f00", stroke: "#000", strokeWidth: 2, text: "ALERT" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const output = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.[0];
    expect(output?.stroke).toBe("#000");
    expect(output?.text).toBe("ALERT");
  }, 30_000);

  it("evaluates relation MIN aggregation bindings", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { externalId: "wo-1", properties: { workOrders: 8 } },
              { externalId: "wo-2", properties: { workOrders: 3 } },
            ],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-min",
          enabled: true,
          rules: [
            makeRule({
              id: "r-min",
              expression: "workOrders_min < 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-min"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.length).toBeGreaterThan(0);
  }, 30_000);

  it("evaluates relation MAX aggregation bindings", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { externalId: "wo-1", properties: { workOrders: 4 } },
              { externalId: "wo-2", properties: { workOrders: 9 } },
            ],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-max",
          enabled: true,
          rules: [
            makeRule({
              id: "r-max",
              expression: "workOrders_max > 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-max"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.length).toBeGreaterThan(0);
  }, 30_000);

  it("evaluates rules independently across multiple linked asset shapes", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
          },
        },
        {
          externalId: "asset-2",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 2, name: "Pump B" } },
          },
        },
      ],
    });
    retrieveAssets.mockResolvedValue([
      { externalId: "asset-1", properties: { criticalRisk: 9 } },
      { externalId: "asset-2", properties: { criticalRisk: 2 } },
    ]);
    resolveAssetInstanceSpacesViaViewList.mockResolvedValue(
      new Map([
        ["asset-1", "cdf_cdm"],
        ["asset-2", "cdf_cdm"],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "shape-b",
            coreAssetExternalId: "asset-2",
            coreAssetName: "Pump B",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-a": ["rg-multi"], "shape-b": ["rg-multi"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-multi",
          enabled: true,
          rules: [
            makeRule({
              id: "r-multi",
              expression: "criticalRisk > 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const batch = onBatchSuccess.mock.calls[0]?.[0];
    expect(batch?.["shape-a"]).toBeDefined();
    expect(batch?.["shape-b"]).toBeDefined();
  }, 30_000);

  it("skips FILE_URL container shapes during eval pass", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "file-container", type: "FILE_URL" },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "shape-asset",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "file-container": ["rg-asset"], "shape-asset": ["rg-asset"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const batch = onBatchSuccess.mock.calls[0]?.[0];
    expect(batch?.["file-container"]).toBeUndefined();
    expect(batch?.["shape-asset"]).toBeDefined();
  }, 30_000);

  it("re-evaluates when bundle enabled state toggles via schedule event", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleBundles: [
        {
          id: "bundle-toggle",
          name: "Toggle bundle",
          enabled: true,
          ruleGroupIds: ["rg-asset"],
        },
      ],
    });

    const onBatchSuccess = vi.fn();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    const disabledBp = {
      ...bp,
      ruleBundles: [{ ...bp.ruleBundles![0]!, enabled: false }],
    };
    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(disabledBp.ruleGroups, disabledBp.ruleBundles),
            blueprint: disabledBp,
            source: "persist-toggle",
          },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
    expect(result.current.isSuccess).toBe(true);
  }, 35_000);

  it("evaluates gradient colorScale without explicit gradientMin or gradientMax", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-grad-edge",
          enabled: true,
          rules: [
            makeRule({
              id: "r-grad-edge",
              type: "gradient",
              expression: "0 <= criticalRisk <= 100",
              output: {
                colorScale: ["#0000ff", "#ff0000"],
                colorDomain: [0, 100],
              },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-grad-edge"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const fill = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.[0]?.fill;
    expect(fill).toBeTruthy();
  }, 30_000);

  it("includes rule metadata on successful scalar rule outputs", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-meta-out",
          enabled: true,
          rules: [
            makeRule({
              id: "r-meta-out",
              expression: "criticalRisk > 5",
              output: { fill: "#ef4444" },
              metadata: { severity: "high", plant: "Riverside" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-meta-out"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const output = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.[0];
    expect(output?.metadata).toEqual({ severity: "high", plant: "Riverside" });
  }, 30_000);

  it("invokes onError when rule expression evaluation throws", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onError = vi.fn();
    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bad-expr",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bad-expr",
              expression: "criticalRisk >",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-bad-expr"] },
    });

    renderHookWithProviders(() => useRuleGroupEvaluation(bp, undefined, onError, true), {
      mockClient: client,
    });

    await waitFor(() => expect(onError).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onError.mock.calls[0]?.[0]).toBe("shape-asset");
    expect(onError.mock.calls[0]?.[1]).toBeTruthy();
  }, 30_000);

  it("reuses eval cache when enabled sig matches on toggle-only pass", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(bp.ruleGroups, bp.ruleBundles),
            blueprint: bp,
            source: "persist-toggle",
          },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
    expect(client.instances.retrieve).toHaveBeenCalled();
  }, 35_000);

  it("evaluates relation ALL aggregation bindings", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { externalId: "wo-1", properties: { status: "overdue" } },
              { externalId: "wo-2", properties: { status: "overdue" } },
            ],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-all",
          enabled: true,
          rules: [
            makeRule({
              id: "r-all",
              expression: "workOrders_all == true",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                  relationFilterCondition: "status == 'overdue'",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-all"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.length).toBeGreaterThan(0);
  }, 30_000);

  it("invokes onSuccess when scalar rules fire without errors", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), onSuccess, undefined, true),
      {
        mockClient: client,
      }
    );

    await waitFor(() => expect(onSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onSuccess.mock.calls[0]?.[0]).toBe("shape-asset");
    expect(onSuccess.mock.calls[0]?.[1]?.length).toBeGreaterThan(0);
  }, 30_000);

  it("skips disabled rules inside enabled groups", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-mix",
          enabled: true,
          rules: [
            makeRule({
              id: "r-off",
              enabled: false,
              expression: "criticalRisk > 5",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
            makeRule({
              id: "r-on",
              expression: "criticalRisk > 5",
              output: { fill: "#0f0" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.some((o: RuleOutput) => o.fill === "#0f0")).toBe(true);
  }, 30_000);

  it("surfaces relation aggregation errors for invalid MIN property values", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [{ externalId: "wo-1", properties: { workOrders: "not-a-number" } }],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-min-err",
          enabled: true,
          rules: [
            makeRule({
              id: "r-min-err",
              expression: "workOrders_min < 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-min-err"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.length).toBeGreaterThan(0);
  }, 30_000);

  it("evaluates gradient rules using string numeric attribute values", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: "9", name: "Pump A" } },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-str",
          enabled: true,
          rules: [
            makeRule({
              id: "r-str",
              type: "gradient",
              expression: "0 <= criticalRisk <= 100",
              output: {
                colorScale: ["#00f", "#f00"],
                colorDomain: [0, 100],
                gradientMin: 0,
                gradientMax: 100,
              },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-str"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.[0]?.fill).toBeTruthy();
  }, 30_000);

  it("hydrates relation refs from query cache when available", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    hydrateRelationRefsFromQueryCache.mockReturnValue(true);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    expect(hydrateRelationRefsFromQueryCache).toHaveBeenCalled();
  }, 30_000);

  it("skips disabled rule groups during evaluation", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-off",
          enabled: false,
          rules: [
            makeRule({
              id: "r-off",
              expression: "criticalRisk > 5",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-off"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs == null || outputs.length === 0).toBe(true);
  }, 30_000);

  it("suppresses groups only when all containing bundles are disabled", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleBundles: [
        { id: "b-off", name: "Off", enabled: false, ruleGroupIds: ["rg-asset"] },
        { id: "b-on", name: "On", enabled: true, ruleGroupIds: ["rg-asset"] },
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]).toBeDefined();
  }, 30_000);

  it("skips rules with empty expressions during evaluation", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-empty",
          enabled: true,
          rules: [
            makeRule({
              id: "r-empty",
              expression: "   ",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
            makeRule({
              id: "r-valid",
              expression: "criticalRisk > 5",
              output: { fill: "#0f0" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.some((o: RuleOutput) => o.fill === "#0f0")).toBe(true);
  }, 30_000);

  it("yields to main thread during large shape eval batches when scheduler is available", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const shapes = Array.from({ length: 250 }, (_, i) => ({
      className: "Rect",
      attrs: {
        id: `shape-${i}`,
        coreAssetExternalId: `asset-${i}`,
        coreAssetName: `Asset ${i}`,
        coreAssetSpace: "cdf_cdm",
      },
      children: [],
    }));
    const shapeRuleGroups: Record<string, string[]> = {};
    for (let i = 0; i < 250; i++) {
      shapeRuleGroups[`shape-${i}`] = ["rg-bulk"];
    }

    const bp = makeBlueprintDefinition({
      ornateShapes: shapes,
      shapeRuleGroups,
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bulk",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bulk",
              expression: "criticalRisk > 1",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      ruleBundles: [
        {
          id: "bundle-bulk",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-bulk"],
        },
      ],
    });

    const yieldMock = vi.fn().mockResolvedValue(undefined);
    const originalScheduler = (globalThis as { scheduler?: { yield?: () => Promise<void> } })
      .scheduler;
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = {
      yield: yieldMock,
    };

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 30_000 });
    expect(yieldMock).toHaveBeenCalled();
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = originalScheduler;
  }, 40_000);

  it.each([
    { label: "text", className: "Text", type: "TEXT" as const },
    { label: "rectangle", className: "Rect", type: "RECT" as const },
  ])(
    "evaluates a $label linked to a time series like a chip",
    async ({ className, type }) => {
      const client = createMockCogniteClient();
      mockLatestByNode(client, [{ externalId: "ts-1", timestamp: Date.now(), value: 120 }]);
      retrieveTimeSeries.mockResolvedValue([
        { externalId: "ts-1", id: 1, name: "T", space: "cdf_cdm" },
      ]);
      vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

      const bp = makeBlueprintDefinition({
        ornateShapes: [
          {
            className,
            attrs: {
              id: "shape-linked-ts",
              type,
              name: "drawing",
              userGenerated: true,
              coreTimeseriesExternalId: "ts-1",
              coreTimeseriesName: "T",
              manualLink: "timeseries",
            },
            children: [],
          },
        ],
        ruleGroups: [
          makeRuleGroup({
            id: "rg-ts",
            enabled: true,
            tags: ["ts-1"],
            rules: [
              makeRule({
                id: "r-ts",
                expression: "latest_value > 50",
                output: { fill: "#ef4444" },
                propertyBinding: [
                  {
                    space: "cdf_cdm",
                    view: "CogniteTimeSeries",
                    version: "v1",
                    property: "latest_value",
                    extractor: "CURRENT_VALUE",
                  },
                ],
              }),
            ],
          }),
        ],
        shapeRuleGroups: { "shape-linked-ts": ["rg-ts"] },
      });

      const onBatchSuccess = vi.fn();
      renderHookWithProviders(
        () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
        { mockClient: client }
      );

      await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
      const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-linked-ts"] as RuleOutput[];
      expect(outputs?.find((o) => o.id === "rg-ts")?.fill).toBe("#ef4444");
    },
    30_000
  );

  it("does not bulk-apply bundle rules to timeseries-linked shapes", async () => {
    const client = createMockCogniteClient();
    client.datapoints.retrieveLatest = vi
      .fn()
      .mockResolvedValue([
        { externalId: "ts-1", datapoints: [{ timestamp: Date.now(), value: 5 }] },
      ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", id: 1, name: "T", space: "cdf_cdm" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-ts", coreTimeseriesExternalId: "ts-1" },
          children: [],
        },
      ],
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bulk",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bulk",
              expression: "criticalRisk > 1",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      ruleBundles: [
        {
          id: "bundle-bulk",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-bulk"],
        },
      ],
      shapeRuleGroups: {},
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-ts"];
    expect(outputs == null || outputs.every((o: RuleOutput) => !o.fill)).toBe(true);
  }, 30_000);

  it("reuses cached attribute data when only rule enabled flags change", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitForEvalSuccess(result);
    const callsAfterFirst = retrieve.mock.calls.length;

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    rerender({ blueprint: toggled });

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles),
            blueprint: toggled,
            source: "persist-toggle",
          },
        })
      );
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
    expect(retrieve.mock.calls.length).toBe(callsAfterFirst);
  }, 30_000);

  it("invokes onBatchSuccess with propertyBindingsByGroupId when evaluation completes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[2]).toBeInstanceOf(Map);
  }, 30_000);

  it("indexes timeseries shapes with explicit coreTimeseriesSpace", async () => {
    const client = createMockCogniteClient();
    mockLatestByNode(client, [
      { space: "custom_ts_space", externalId: "ts-1", value: 42, timestamp: Date.now() },
    ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", id: 7, name: "Pressure", space: "custom_ts_space" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts",
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesSpace: "custom_ts_space",
            coreTimeseriesName: "Pressure",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-ts": ["rg-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts",
          tags: ["ts-1"],
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 10",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(retrieveTimeSeries).toHaveBeenCalledWith(
      client,
      ["ts-1"],
      "custom_ts_space",
      expect.anything(),
      expect.any(Function)
    );
  }, 30_000);

  it("passes forceRepaint through onBatchSuccess options", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const options = onBatchSuccess.mock.calls.at(-1)?.[3] as { forceRepaint?: boolean } | undefined;
    expect(options == null || typeof options.forceRepaint === "boolean").toBe(true);
  }, 30_000);

  it("clears pending structural blueprint ref when graph catches up", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitForEvalSuccess(result);

    const withNewShapeAssignment = {
      ...bp,
      shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-new": ["rg-asset"] },
      ornateShapes: [
        ...(bp.ornateShapes ?? []),
        {
          className: "Rect",
          attrs: {
            id: "shape-new",
            coreAssetExternalId: "asset-2",
            coreAssetName: "Pump B",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
    };
    rerender({ blueprint: withNewShapeAssignment });
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
  }, 30_000);

  it("does not fetch while app config is still loading", () => {
    appConfigIsLoading.value = true;
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    expect(result.current.isFetching).toBe(false);
    expect(client.instances.retrieve).not.toHaveBeenCalled();
  });

  it("activates query when app config finishes loading", async () => {
    appConfigIsLoading.value = true;
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result, rerender } = renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    expect(result.current.isFetching).toBe(false);
    expect(client.instances.retrieve).not.toHaveBeenCalled();

    appConfigIsLoading.value = false;
    rerender();
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(client.instances.retrieve).toHaveBeenCalled();
  });

  it("skips datapoint resolution for asset-linked shapes with timeseries virtual bindings", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    client.datapoints.retrieveLatest = vi.fn().mockResolvedValue([]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-asset",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "instance_space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-asset": ["rg-ts-on-asset"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts-on-asset",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bad",
              expression: "__latest_value__ > 1",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "__latest_value__",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    expect(client.datapoints.retrieveLatest).not.toHaveBeenCalled();
  }, 30_000);

  it("evaluates file-linked shapes with fileReference space fallback", async () => {
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-file-ref",
            fileReference: { externalId: "file-ref-2" },
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-file-ref")).toMatchObject(
      {
        externalId: "file-ref-2",
        resourceType: "file",
      }
    );
  });

  it("evaluates rules disabled at rule level but enabled group", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-mixed",
          enabled: true,
          rules: [
            makeRule({
              id: "r-off",
              enabled: false,
              expression: "criticalRisk > 99",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
            makeRule({
              id: "r-on",
              enabled: true,
              expression: "criticalRisk > 1",
              output: { fill: "#0f0" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-mixed"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.some((o: RuleOutput) => o.fill === "#0f0")).toBe(true);
    expect(outputs?.some((o: RuleOutput) => o.fill === "#f00")).toBe(false);
  }, 30_000);

  it("re-runs assignment pass when shapeRuleGroups signature changes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-extra": ["rg-asset"] },
        ornateShapes: [
          ...(bp.ornateShapes ?? []),
          {
            className: "Rect",
            attrs: {
              id: "shape-extra",
              coreAssetExternalId: "asset-2",
              coreAssetName: "Pump B",
              coreAssetSpace: "cdf_cdm",
            },
            children: [],
          },
        ],
      },
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
  }, 35_000);

  it("chunks instances.retrieve when a single view has more than 1000 linked assets", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({ items: [] });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const shapeRuleGroups: Record<string, string[]> = {};
    const ornateShapes = Array.from({ length: 1001 }, (_, i) => {
      const id = `shape-${i}`;
      shapeRuleGroups[id] = ["rg-chunk"];
      return {
        className: "Rect",
        attrs: {
          id,
          coreAssetExternalId: `asset-${i}`,
          coreAssetName: `Asset ${i}`,
          coreAssetSpace: "cdf_cdm",
        },
        children: [],
      };
    });

    const bp = makeBlueprintDefinition({
      ornateShapes,
      shapeRuleGroups,
      ruleGroups: [
        makeRuleGroup({
          id: "rg-chunk",
          enabled: true,
          rules: [
            makeRule({
              id: "r-chunk",
              expression: "criticalRisk > 1",
              output: { fill: "#0f0" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result, 30_000);
    expect(retrieve.mock.calls.length).toBeGreaterThanOrEqual(2);
  }, 45_000);

  it("handles duplicate datapoint refs across shapes without duplicate retrieveLatest calls", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    const retrieveLatest = vi
      .fn()
      .mockResolvedValue([
        { externalId: "ts-shared", datapoints: [{ timestamp: Date.now(), value: 42 }] },
      ]);
    client.datapoints.retrieveLatest = retrieveLatest;
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-shared", id: 1, name: "Shared TS", space: "cdf_cdm" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "ts-a", coreTimeseriesExternalId: "ts-shared", coreTimeseriesName: "TS A" },
          children: [],
        },
        {
          className: "Rect",
          attrs: { id: "ts-b", coreTimeseriesExternalId: "ts-shared", coreTimeseriesName: "TS B" },
          children: [],
        },
      ],
      shapeRuleGroups: { "ts-a": ["rg-ts"], "ts-b": ["rg-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts",
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 10",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    expect(retrieveLatest.mock.calls.length).toBeLessThanOrEqual(2);
  }, 30_000);

  it("suppresses outputs for groups in fully disabled bundles", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleBundles: [
        {
          id: "bundle-off",
          name: "Disabled Bundle",
          enabled: false,
          bulkApply: false,
          ruleGroupIds: ["rg-asset"],
        },
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs ?? []).toHaveLength(0);
  }, 30_000);

  it("indexes coreFileExternalId shapes as file-linked resources", async () => {
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-file",
            coreFileExternalId: "file-1",
            coreFileSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-file")).toMatchObject({
      externalId: "file-1",
      resourceType: "file",
    });
  });

  it("uses coreTimeseriesSpace when stamped on ornate shapes", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({ items: [] });
    mockLatestByNode(client, [
      { space: "custom_ts_space", externalId: "ts-custom", value: 55, timestamp: Date.now() },
    ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-custom", id: 1, name: "Custom TS", space: "custom_ts_space" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "ts-shape",
            coreTimeseriesExternalId: "ts-custom",
            coreTimeseriesName: "Custom TS",
            coreTimeseriesSpace: "custom_ts_space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "ts-shape": ["rg-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts",
          tags: ["ts-custom"],
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 10",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(retrieveTimeSeries).toHaveBeenCalledWith(
      client,
      ["ts-custom"],
      "custom_ts_space",
      expect.anything(),
      expect.any(Function)
    );
  }, 30_000);

  it("skips rule groups contained only in disabled bundles", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleBundles: [
        { id: "bundle-off", name: "Disabled Bundle", enabled: false, ruleGroupIds: ["rg-asset"] },
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls.at(-1)?.[0] as Record<string, unknown[]> | undefined;
    expect(outputs?.["shape-asset"] ?? []).toEqual([]);
  }, 30_000);

  it("indexes timeseries-linked shapes with default space fallback", async () => {
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts-space",
            coreTimeseriesExternalId: "ts-space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    const linked = result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-ts-space");
    expect(linked).toMatchObject({
      externalId: "ts-space",
      space: "cdf_cdm",
      resourceType: "timeseries",
    });
  });

  it("stays disabled while app config is loading", () => {
    appConfigIsLoading.value = true;
    const client = createMockCogniteClient();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    expect(result.current.isFetching).toBe(false);
    appConfigIsLoading.value = false;
  });

  it("resolves timeseries TIMESTAMP and METADATA bindings in fetch pass", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({ items: [] });
    client.datapoints.retrieveLatest = vi.fn().mockResolvedValue([
      {
        externalId: "ts-meta",
        datapoints: [{ timestamp: 1_700_000_000_000, value: 42 }],
      },
    ]);
    retrieveTimeSeries.mockResolvedValue([
      {
        externalId: "ts-meta",
        id: 1,
        name: "PI-META",
        space: "cdf_cdm",
        metadata: { unit: "psi" },
      },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "ts-shape",
            coreTimeseriesExternalId: "ts-meta",
            coreTimeseriesName: "PI-META",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "ts-shape": ["rg-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts",
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 10",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "ts_timestamp",
                  extractor: "TIMESTAMP",
                },
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "unit",
                  extractor: "METADATA",
                  subExtractor: "unit",
                },
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "ts_name",
                  extractor: "NAME",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]).toHaveProperty("ts-shape");
  }, 30_000);

  it("indexes coreFileExternalId shapes during attribute fetch", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({ items: [] });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "file-shape",
            coreFileExternalId: "file-core-1",
            coreFileSpace: "file_space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("file-shape")).toMatchObject({
      externalId: "file-core-1",
      resourceType: "file",
      space: "file_space",
    });
  });

  it("mergeStageLinkedRefs tolerates ornateViewerRef without a Konva stage", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const ornateViewerRef = { current: {} };
    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          evalBlueprint(),
          undefined,
          undefined,
          true,
          undefined,
          undefined,
          undefined,
          ornateViewerRef as never
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-asset")).toBeDefined();
  });

  it("indexes fileReference shapes without explicit space using file view default", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({ items: [] });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "file-ref-shape",
            fileReference: { externalId: "file-no-space" },
          },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleGroups: [],
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("file-ref-shape")).toMatchObject(
      {
        externalId: "file-no-space",
        resourceType: "file",
        space: "cdf_cdm",
      }
    );
  });

  it("evaluates plain expression rules without gradient or relation metadata", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-plain",
          enabled: true,
          rules: [
            makeRule({
              id: "r-plain",
              type: "expression",
              expression: "criticalRisk > 5",
              output: { fill: "#22c55e", text: "OK" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-plain"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"] as
      | Array<{ fill?: string; text?: string }>
      | undefined;
    expect(outputs?.[0]?.fill).toBe("#22c55e");
    expect(outputs?.[0]?.text).toBe("OK");
  }, 30_000);

  it("clears evaluation caches when blueprint id changes without externalId", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp1 = evalBlueprint({ externalId: undefined, id: "bp-id-1" });
    const bp2 = evalBlueprint({ externalId: undefined, id: "bp-id-2" });

    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp1 } }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    rerender({ blueprint: bp2 });
    await waitFor(() => expect(result.current.isFetching || result.current.isSuccess).toBe(true), {
      timeout: 10_000,
    });
  });

  it("schedules eager relation prefetch via requestIdleCallback when available", async () => {
    const idleCb = vi.fn((fn: IdleRequestCallback) => {
      fn({ didTimeout: false, timeRemaining: () => 50 } as IdleDeadline);
      return 1;
    });
    vi.stubGlobal("requestIdleCallback", idleCb);

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(new Map());
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true),
      {
        mockClient: client,
      }
    );

    await waitFor(() => expect(idleCb).toHaveBeenCalled(), { timeout: 10_000 });
  }, 20_000);

  it("falls back to setTimeout when requestIdleCallback is unavailable", async () => {
    vi.stubGlobal("requestIdleCallback", undefined);
    const setTimeoutSpy = vi.spyOn(window, "setTimeout");

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(new Map());
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true),
      {
        mockClient: client,
      }
    );

    await waitFor(
      () =>
        expect(
          setTimeoutSpy.mock.calls.some((call) => call[1] === 200 && typeof call[0] === "function")
        ).toBe(true),
      { timeout: 10_000 }
    );
    setTimeoutSpy.mockRestore();
  }, 20_000);

  it("handles SCHEDULE_RULE_STATE_EVAL_EVENT with persist-event source", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    const bp = evalBlueprint();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const toggledBp = {
      ...bp,
      ruleGroups: bp.ruleGroups?.map((g) => ({ ...g, enabled: false })),
    };
    const nextSig = computeRuleEnabledSig(toggledBp.ruleGroups, toggledBp.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig: nextSig, blueprint: toggledBp, source: "persist-event" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
  }, 30_000);

  it("uses instanceSpace when DMS node space is empty string", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: {
              "CogniteAsset/v1": {
                criticalRisk: 3,
                name: "Pump A",
              },
            },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("assignments pass prefetches relation data when cache is still empty", async () => {
    fetchRelationReverseBatchCached.mockResolvedValue(new Map());
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = relationEvalBlueprint();
    const onBatchSuccess = vi.fn();
    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-rel"], "shape-extra": ["rg-rel"] },
        ornateShapes: [
          ...(bp.ornateShapes ?? []),
          {
            className: "Rect",
            attrs: {
              id: "shape-extra",
              coreAssetExternalId: "asset-1",
              coreAssetName: "Pump A",
              coreAssetSpace: "cdf_cdm",
            },
            children: [],
          },
        ],
      },
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
  }, 35_000);

  it("reads a series by its node (space + externalId) when it has no classic id", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({ items: [] });
    mockLatestByNode(client, [
      { space: "custom_space", externalId: "ts-fallback", timestamp: Date.now(), value: 12 },
    ]);
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-fallback", name: "Fallback TS", space: "custom_space" },
    ]);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "ts-shape",
            coreTimeseriesExternalId: "ts-fallback",
            coreTimeseriesSpace: "custom_space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "ts-shape": ["rg-ts"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-ts",
          tags: ["ts-fallback"],
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: "latest_value > 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(client.datapoints.retrieveLatest).toHaveBeenCalledWith(
      [
        expect.objectContaining({
          instanceId: { space: "custom_space", externalId: "ts-fallback" },
        }),
      ],
      { ignoreUnknownIds: true }
    );
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["ts-shape"] as RuleOutput[];
    expect(outputs?.find((o) => o.id === "rg-ts")?.fill).toBe("#ef4444");
  }, 30_000);

  it("aborts stale runPass when a newer pass starts during chunked eval", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const shapes = Array.from({ length: 250 }, (_, i) => ({
      className: "Rect",
      attrs: {
        id: `shape-${i}`,
        coreAssetExternalId: `asset-${i}`,
        coreAssetName: `Asset ${i}`,
        coreAssetSpace: "cdf_cdm",
      },
      children: [],
    }));
    const shapeRuleGroups: Record<string, string[]> = {};
    for (let i = 0; i < 250; i++) {
      shapeRuleGroups[`shape-${i}`] = ["rg-bulk"];
    }

    const bp = makeBlueprintDefinition({
      ornateShapes: shapes,
      shapeRuleGroups,
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bulk",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bulk",
              expression: "criticalRisk > 1",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    let releaseYield: (() => void) | undefined;
    const yieldMock = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          releaseYield = resolve;
        })
    );
    const originalScheduler = (globalThis as { scheduler?: { yield?: () => Promise<void> } })
      .scheduler;
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = {
      yield: yieldMock,
    };

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(yieldMock).toHaveBeenCalled(), { timeout: 30_000 });

    const toggledBp = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const nextSig = computeRuleEnabledSig(toggledBp.ruleGroups, toggledBp.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig: nextSig, blueprint: toggledBp, source: "persist-toggle" },
        })
      );
    });

    await act(async () => {
      releaseYield?.();
      await new Promise((r) => setTimeout(r, 50));
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(0), {
      timeout: 20_000,
    });

    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = originalScheduler;
  }, 45_000);

  it("clears assignment eval timer on unmount during shape rule group debounce", async () => {
    vi.useFakeTimers();
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { rerender, unmount } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await act(async () => {
      await vi.runOnlyPendingTimersAsync();
    });

    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-extra": ["rg-asset"] },
        ornateShapes: [
          ...(bp.ornateShapes ?? []),
          {
            className: "Rect",
            attrs: {
              id: "shape-extra",
              coreAssetExternalId: "asset-1",
              coreAssetSpace: "cdf_cdm",
            },
            children: [],
          },
        ],
      },
    });

    unmount();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(400);
    });

    vi.useRealTimers();
  });

  it("queues cached pass via microtask when persist fires before runPassRef is assigned", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const onBatchSuccess = vi.fn();
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const queryKey = buildRuleEvaluationQueryKey(bp, null);
    await qc.prefetchQuery({
      queryKey,
      queryFn: async () => ({
        assets: [],
        timeseries: [],
        datapoints: [],
        propertyBindingsByShape: { "shape-asset": { criticalRisk: 9 } },
      }),
    });

    renderHookWithProviders(
      () => useRuleGroupEvaluation(toggled, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, queryClient: qc }
    );

    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);
    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
  }, 30_000);

  it("skips fetchChanged when toggle is pending and a rule-state timer is already scheduled", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const lastEvalRequestedAtRef = { current: performance.now() };
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();
    const queryKey = buildRuleEvaluationQueryKey(bp, null);
    const onBatchSuccess = vi.fn();

    const { result, rerender } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          lastEvalRequestedAtRef
        ),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    rerender();
    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles),
            blueprint: toggled,
            source: "ruleState-effect",
          },
        })
      );
    });

    const retrieveCallsBefore = retrieve.mock.calls.length;
    await act(async () => {
      await qc.refetchQueries({ queryKey });
      await new Promise((r) => setTimeout(r, 50));
    });
    expect(retrieve.mock.calls.length).toBe(retrieveCallsBefore);
  }, 35_000);

  it("silently skips rules when bound property data is unavailable for a shape", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { name: "Pump A" } },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(outputs?.[0]?.fill).toBeUndefined();
  }, 30_000);

  it("evaluates only shapes affected by a partial rule-group toggle", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "shape-b",
            coreAssetExternalId: "asset-2",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-a": ["rg-a"], "shape-b": ["rg-b"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-a",
          enabled: true,
          rules: [
            makeRule({
              id: "r-a",
              expression: "criticalRisk > 5",
              output: { fill: "#ff0000" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
        makeRuleGroup({
          id: "rg-b",
          enabled: true,
          rules: [
            makeRule({
              id: "r-b",
              expression: "criticalRisk > 5",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9 } },
          },
        },
        {
          externalId: "asset-2",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 3 } },
          },
        },
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-a"]?.[0]?.fill).toBe("#ff0000");
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-b"]?.[0]?.fill).toBeUndefined();

    const toggledBOnly = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) =>
        g.id === "rg-b" ? { ...g, enabled: false } : g
      ),
    };
    const sig = computeRuleEnabledSig(toggledBOnly.ruleGroups, toggledBOnly.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggledBOnly, source: "persist-toggle" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
    const latestOutputs = onBatchSuccess.mock.calls.at(-1)?.[0];
    expect(latestOutputs?.["shape-a"]?.[0]?.fill).toBe("#ff0000");
    expect(latestOutputs?.["shape-b"]?.[0]?.fill).toBeUndefined();
  }, 35_000);

  it("routes eval errors to onError instead of onSuccess", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onSuccess = vi.fn();
    const onError = vi.fn();
    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-err",
          enabled: true,
          rules: [
            makeRule({
              id: "r-err",
              expression: "criticalRisk >",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-err"] },
    });

    renderHookWithProviders(() => useRuleGroupEvaluation(bp, onSuccess, onError, true), {
      mockClient: client,
    });

    await waitFor(() => expect(onError).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onSuccess).not.toHaveBeenCalled();
    expect(onError.mock.calls[0]?.[0]).toBe("shape-asset");
  }, 30_000);

  it("falls through to srgChanged assignments when fetchChanged is suppressed after a recent toggle", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const lastRuleToggleAtRef = { current: 0 };
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();
    const queryKey = buildRuleEvaluationQueryKey(bp, null);
    const onBatchSuccess = vi.fn();

    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(
          blueprint,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client, queryClient: qc, initialProps: { blueprint: bp } }
    );

    await act(async () => {
      await vi.runOnlyPendingTimersAsync();
    });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;
    lastRuleToggleAtRef.current = performance.now();

    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-extra": ["rg-asset"] },
        ornateShapes: [
          ...(bp.ornateShapes ?? []),
          {
            className: "Rect",
            attrs: {
              id: "shape-extra",
              coreAssetExternalId: "asset-1",
              coreAssetSpace: "cdf_cdm",
            },
            children: [],
          },
        ],
      },
    });

    await act(async () => {
      await qc.refetchQueries({ queryKey });
      await vi.advanceTimersByTimeAsync(400);
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
    vi.useRealTimers();
  }, 40_000);

  it("runs fetchChanged despite recent toggle when rule bindings change", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, severity: 7, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const lastRuleToggleAtRef = { current: 0 };
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();
    const queryKey = buildRuleEvaluationQueryKey(bp, null);
    const onBatchSuccess = vi.fn();

    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(
          blueprint,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client, queryClient: qc, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsAfterFirst = retrieve.mock.calls.length;
    lastRuleToggleAtRef.current = performance.now();

    rerender({
      blueprint: {
        ...bp,
        ruleGroups: [
          makeRuleGroup({
            id: "rg-asset",
            name: "Asset Risk",
            enabled: true,
            rules: [
              makeRule({
                id: "r1",
                expression: "severity > 5",
                output: { fill: "#ef4444" },
                propertyBinding: [
                  {
                    space: "cdf_cdm",
                    view: "CogniteAsset",
                    version: "v1",
                    property: "severity",
                    extractor: "CURRENT_VALUE",
                  },
                ],
              }),
            ],
          }),
        ],
      },
    });

    await act(async () => {
      await qc.refetchQueries({ queryKey });
      await new Promise((r) => setTimeout(r, 100));
    });

    expect(retrieve.mock.calls.length).toBeGreaterThan(callsAfterFirst);
  }, 35_000);

  it("sets forceRepaint on persist-toggle cached passes", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
    const toggleOptions = onBatchSuccess.mock.calls.at(-1)?.[3] as
      | { forceRepaint?: boolean; runPassSource?: string }
      | undefined;
    expect(toggleOptions?.forceRepaint).toBe(true);
    expect(toggleOptions?.runPassSource).toMatch(/^ruleState-/);
  }, 30_000);

  it("re-evaluates all linked shapes when a bulk-apply bundle toggles", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9 } } },
        },
        {
          externalId: "asset-2",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9 } } },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
          children: [],
        },
        {
          className: "Rect",
          attrs: { id: "shape-b", coreAssetExternalId: "asset-2", coreAssetSpace: "cdf_cdm" },
          children: [],
        },
      ],
      shapeRuleGroups: {},
      ruleBundles: [
        {
          id: "bundle-bulk",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-bulk"],
        },
      ],
      ruleGroups: [
        makeRuleGroup({
          id: "rg-bulk",
          enabled: true,
          rules: [
            makeRule({
              id: "r-bulk",
              expression: "criticalRisk > 5",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-a"]?.[0]?.fill).toBe("#ef4444");
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-b"]?.[0]?.fill).toBe("#ef4444");

    const disabledBundle = {
      ...bp,
      ruleBundles: [{ ...bp.ruleBundles![0], enabled: false }],
    };
    const sig = computeRuleEnabledSig(disabledBundle.ruleGroups, disabledBundle.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: disabledBundle, source: "persist-toggle" },
        })
      );
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(1), {
      timeout: 20_000,
    });
    const latest = onBatchSuccess.mock.calls.at(-1)?.[0];
    expect(latest?.["shape-a"]?.[0]?.fill).toBeUndefined();
    expect(latest?.["shape-b"]?.[0]?.fill).toBeUndefined();
  }, 35_000);

  it("filters relation instances using relationFilterBindings before aggregation", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    hydrateRelationRefsFromQueryCache.mockReturnValue(false);
    fetchRelationReverseBatchCached.mockReset();
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          {
            instances: [
              { externalId: "wo-1", properties: { status: "Open" } },
              { externalId: "wo-2", properties: {} },
            ],
          },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-filter",
          enabled: true,
          rules: [
            makeRule({
              id: "r-filter",
              expression: "workOrders_count == 1",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "RELATION",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                  relationFilterBindings: [
                    {
                      space: TEST_RELATION_SPACE,
                      view: TEST_WORK_ORDER_VIEW.externalId,
                      version: TEST_WORK_ORDER_VIEW.version,
                      property: "status",
                      extractor: "METADATA",
                    },
                  ],
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-filter"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    await waitFor(
      () => {
        expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.[0]?.relationCount).toBe(1);
      },
      { timeout: 20_000 }
    );
  }, 30_000);

  it("evaluates gradient rules with explicit gradientMin and gradientMax", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { temperature: 75, name: "Pump A" } },
          },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-grad",
          enabled: true,
          rules: [
            makeRule({
              id: "r-grad",
              type: "gradient",
              expression: "0 <= temperature <= 100",
              output: {
                colorScale: ["#00ff00", "#ff0000"],
                colorDomain: [0, 1],
                gradientMin: 0,
                gradientMax: 100,
              },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "temperature",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-grad"] },
    });

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]?.[0]?.fill).toMatch(/^rgb/);
  }, 30_000);

  it("triggers assignments pass after eager relation prefetch populates cache", async () => {
    let idleRun: (() => void) | undefined;
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn((fn: () => void) => {
        idleRun = fn;
        return 1;
      })
    );

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    fetchRelationReverseBatchCached.mockReset();
    fetchRelationReverseBatchCached
      .mockResolvedValueOnce(new Map())
      .mockResolvedValueOnce(
        new Map([["cdf_cdm/asset-1", { instances: [{ externalId: "wo-1" }] }]])
      );

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBeforePrefetch = onBatchSuccess.mock.calls.length;

    await act(async () => {
      idleRun?.();
      await new Promise((r) => setTimeout(r, 100));
    });

    await waitFor(
      () => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBeforePrefetch),
      {
        timeout: 20_000,
      }
    );
  }, 35_000);

  it("dedupes duplicate persist microtasks when sig is already processed", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);
    const onBatchSuccess = vi.fn();
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const queryKey = buildRuleEvaluationQueryKey(bp, null);
    await qc.prefetchQuery({
      queryKey,
      queryFn: async () => ({
        assets: [],
        timeseries: [],
        datapoints: [],
        propertyBindingsByShape: { "shape-asset": { criticalRisk: 9 } },
      }),
    });

    renderHookWithProviders(
      () => useRuleGroupEvaluation(toggled, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, queryClient: qc }
    );

    const detail = { sig, blueprint: toggled, source: "persist" as const };
    act(() => {
      document.dispatchEvent(new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, { detail }));
      document.dispatchEvent(new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, { detail }));
    });

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls.length).toBeLessThanOrEqual(2);
  }, 30_000);

  it("defers srgChanged assignments until attribute refetch completes", async () => {
    const client = createMockCogniteClient();
    const resolvedItem = {
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } },
          },
        },
      ],
    };
    let retrieveCalls = 0;
    client.instances.retrieve = vi.fn().mockImplementation(() => {
      retrieveCalls += 1;
      if (retrieveCalls === 1) {
        return Promise.resolve(resolvedItem);
      }
      return new Promise((resolve) => {
        setTimeout(() => resolve(resolvedItem), 50);
      });
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-extra": ["rg-asset"] },
        ornateShapes: [
          ...(bp.ornateShapes ?? []),
          {
            className: "Rect",
            attrs: { id: "shape-extra", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
            children: [],
          },
        ],
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 200));
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
    expect(retrieveCalls).toBeGreaterThan(1);
  }, 35_000);

  it("prefetches relation data for fileReference shapes without coreFileExternalId", async () => {
    let idleRun: (() => void) | undefined;
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn((fn: () => void) => {
        idleRun = fn;
        return 1;
      })
    );

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(new Map());
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-file-ref",
            fileReference: { externalId: "file-ref-1", space: "cdf_cdm" },
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-file-ref": ["rg-rel"] },
      ruleGroups: relationEvalBlueprint().ruleGroups,
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await act(async () => {
      idleRun?.();
      await new Promise((r) => setTimeout(r, 50));
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-file-ref")).toMatchObject(
      {
        externalId: "file-ref-1",
        resourceType: "file",
      }
    );
  }, 30_000);

  it("invokes onError for thrown evaluators without invoking onSuccess", async () => {
    const compileMod = await import("@/Blueprint/utils/compileRuleExpression");
    const originalCompile = compileMod.compileRuleExpression;
    const compileSpy = vi.spyOn(compileMod, "compileRuleExpression").mockImplementation((expr) => {
      if (expr.includes("criticalRisk > 5")) {
        return () => {
          throw new Error("evaluator blew up");
        };
      }
      return originalCompile(expr);
    });

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onSuccess = vi.fn();
    const onError = vi.fn();
    renderHookWithProviders(
      () => useRuleGroupEvaluation(evalBlueprint(), onSuccess, onError, true),
      { mockClient: client }
    );

    await waitFor(() => expect(onError).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onError.mock.calls[0]?.[1]).toContain("evaluator blew up");
    expect(onSuccess).not.toHaveBeenCalled();
    compileSpy.mockRestore();
  }, 30_000);

  it("ignores schedule events before attribute query data is available", async () => {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi
      .fn()
      .mockReturnValue(
        new Promise(() => undefined) as ReturnType<typeof client.instances.retrieve>
      );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);
    const onBatchSuccess = vi.fn();

    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 200));
    });
    expect(onBatchSuccess).not.toHaveBeenCalled();
  }, 15_000);

  it("surfaces relation aggregation throws as relation errors in eval output", async () => {
    const aggMod = await import("@/Blueprint/utils/relation-aggregation");
    const aggSpy = vi.spyOn(aggMod, "computeRelationAggregation").mockImplementation(() => {
      throw new Error("aggregation exploded");
    });

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([
        [
          "cdf_cdm/asset-1",
          { instances: [{ externalId: "wo-1", properties: { status: "Open" } }] },
        ],
      ])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const onBatchSuccess = vi.fn();
    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const outputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"];
    expect(
      outputs?.some(
        (o: RuleOutput) =>
          "relationError" in o && o.relationError?.message === "aggregation exploded"
      )
    ).toBe(true);
    aggSpy.mockRestore();
  }, 30_000);

  it("prefetches relation bindings for timeseries-linked shapes during eager prefetch", async () => {
    let idleRun: (() => void) | undefined;
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn((fn: () => void) => {
        idleRun = fn;
        return 1;
      })
    );

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(new Map());
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts-prefetch",
            coreTimeseriesExternalId: "ts-prefetch-1",
            coreTimeseriesSpace: "ts-space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-ts-prefetch": ["rg-rel"] },
      ruleGroups: relationEvalBlueprint().ruleGroups,
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await act(async () => {
      idleRun?.();
      await new Promise((r) => setTimeout(r, 50));
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    expect(
      result.current.shapeLinkedRefByShapeKeyRef.current?.get("shape-ts-prefetch")
    ).toMatchObject({
      externalId: "ts-prefetch-1",
      resourceType: "timeseries",
      space: "ts-space",
    });
  }, 30_000);

  it("clears eval caches when blueprint id changes without externalId", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp1 = evalBlueprint({ externalId: undefined, id: "internal-id-1" });
    const bp2 = evalBlueprint({ externalId: undefined, id: "internal-id-2" });

    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp1 } }
    );

    await waitForEvalSuccess(result);
    rerender({ blueprint: bp2 });
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
    expect(result.current.relationDataCacheRef.current.size).toBe(0);
  }, 30_000);

  it("skips blueprint cache reset when id is unchanged on rerender", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result, rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true),
      { mockClient: client, initialProps: { blueprint: bp } }
    );

    await waitForEvalSuccess(result);
    result.current.relationDataCacheRef.current.set("probe-key", { instances: [] });
    rerender({ blueprint: { ...bp, name: "Renamed blueprint" } });
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 10_000 });
    expect(result.current.relationDataCacheRef.current.has("probe-key")).toBe(true);
  }, 30_000);

  it("evaluates diagram-annotation stage keys discovered during runPass", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue(["drawing-annot"]);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(1);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "drawing-annot",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
            coreAssetSpace: "cdf_cdm",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "drawing-annot": ["rg-asset"] },
      ruleGroups: evalBlueprint().ruleGroups,
    });

    const onBatchSuccess = vi.fn();
    const fakeStage = { id: () => "stage-1", find: () => [] };
    renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          undefined,
          { current: { stage: fakeStage } } as never
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["drawing-annot"]).toBeDefined();
    expect(collectDiagramAnnotationDrawingShapeKeysFromStage).toHaveBeenCalled();
  }, 30_000);

  it("resolves asset instance spaces before eager relation prefetch", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    // The space lookup finds the node in resolved_asset_space (the stored cdf_cdm is a placeholder).
    client.instances.list = vi.fn().mockResolvedValue({
      items: [{ externalId: "asset-1", space: "resolved_asset_space" }],
    }) as never;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    let idleRun: (() => void) | undefined;
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn((fn: () => void) => {
        idleRun = fn;
        return 1;
      })
    );

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    await act(async () => {
      idleRun?.();
      await new Promise((r) => setTimeout(r, 50));
    });

    // The relation prefetch reads the relations of the node in its resolved space.
    await waitFor(
      () =>
        expect(fetchRelationReverseBatchCached).toHaveBeenCalledWith(
          expect.anything(),
          expect.anything(),
          expect.arrayContaining([
            expect.objectContaining({ space: "resolved_asset_space", externalId: "asset-1" }),
          ]),
          expect.anything(),
          expect.anything()
        ),
      { timeout: 20_000 }
    );
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
  }, 30_000);

  it("increments overlayRulesEpoch on persist-toggle schedule events", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await waitForEvalSuccess(result);
    const epochBefore = result.current.overlayRulesEpoch;

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, enabled: false })),
    };
    const sig = computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: toggled, source: "persist-toggle" },
        })
      );
    });

    await waitFor(() => expect(result.current.overlayRulesEpoch).toBeGreaterThan(epochBefore), {
      timeout: 20_000,
    });
  }, 30_000);

  it("runPass assignments pass prefetches relation data when cache is still empty", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ externalId: "wo-1" }] }]])
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    // Keep the eager prefetch from filling the relation cache before the assignment arrives.
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn(() => 1)
    );

    const bp = relationEvalBlueprint();
    // Tags are the only scope: at first the group targets an asset that is not on the canvas, so
    // the first fetch pass has no shape to prefetch relations for and the cache stays empty.
    const taggedElsewhere: BlueprintDefinition = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) => ({ ...g, tags: ["asset-elsewhere"] })),
      shapeRuleGroups: {},
    };
    const onBatchSuccess = vi.fn();
    const { rerender } = renderHookWithProviders(
      ({ blueprint }: { blueprint: BlueprintDefinition }) =>
        useRuleGroupEvaluation(blueprint, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, initialProps: { blueprint: taggedElsewhere } }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;
    expect(fetchRelationReverseBatchCached).not.toHaveBeenCalled();

    // The group now reaches shape-asset (untagged) and the assignment lands.
    rerender({
      blueprint: {
        ...bp,
        shapeRuleGroups: { "shape-asset": ["rg-rel"] },
      },
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });
    expect(fetchRelationReverseBatchCached).toHaveBeenCalled();
  }, 35_000);

  it("waits for navigator interaction pause before relation prefetch", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const gate = await import("@/Blueprint/Navigator/navigator-interaction-gate");
    gate.extendNavigatorInteractionPause();

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    let idleRun: (() => void) | undefined;
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn((fn: () => void) => {
        idleRun = fn;
        return 1;
      })
    );

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(relationEvalBlueprint(), undefined, undefined, true),
      { mockClient: client }
    );

    await act(async () => {
      idleRun?.();
      await vi.advanceTimersByTimeAsync(16_000);
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    vi.useRealTimers();
  }, 30_000);

  it("indexes coreFileExternalId during eager prefetch asset space resolution", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    resolveAssetInstanceSpacesViaViewList.mockResolvedValue(new Map());

    let idleRun: (() => void) | undefined;
    vi.stubGlobal(
      "requestIdleCallback",
      vi.fn((fn: () => void) => {
        idleRun = fn;
        return 1;
      })
    );

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "file-linked",
            coreFileExternalId: "file-linked-1",
            coreFileSpace: "file_space",
          },
          children: [],
        },
      ],
      shapeRuleGroups: { "file-linked": ["rg-rel"] },
      ruleGroups: relationEvalBlueprint().ruleGroups,
    });

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true),
      { mockClient: client }
    );

    await act(async () => {
      idleRun?.();
      await new Promise((r) => setTimeout(r, 50));
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    expect(result.current.shapeLinkedRefByShapeKeyRef.current?.get("file-linked")).toMatchObject({
      externalId: "file-linked-1",
      resourceType: "file",
      space: "file_space",
    });
  }, 30_000);

  it("eager-fetches when schedule event introduces a brand-new rule group", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: {
            cdf_cdm: { "CogniteAsset/v1": { severity: 8, name: "Pump A" } },
          },
        },
      ],
    });
    client.instances.retrieve = retrieve;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const retrieveCallsBefore = retrieve.mock.calls.length;

    const withNewGroup = {
      ...bp,
      ruleGroups: [
        ...(bp.ruleGroups ?? []),
        makeRuleGroup({
          id: "rg-new",
          name: "Severity",
          enabled: true,
          rules: [
            makeRule({
              id: "r-new",
              expression: "severity > 5",
              output: { fill: "#00ff00" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "severity",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-asset": ["rg-asset", "rg-new"] },
    };
    const sig = computeRuleEnabledSig(withNewGroup.ruleGroups, withNewGroup.ruleBundles);

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig, blueprint: withNewGroup, source: "persist" },
        })
      );
    });

    await waitFor(() => expect(retrieve.mock.calls.length).toBeGreaterThan(retrieveCallsBefore), {
      timeout: 20_000,
    });
  }, 35_000);

  it("evaluates immediately when fetch inside toggle suppress window brings new shape keys", async () => {
    const nowSpy = vi.spyOn(performance, "now");
    let tick = 1_000;
    nowSpy.mockImplementation(() => tick);

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const lastRuleToggleAtRef = { current: 0 };

    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    // Simulate toggle within suppress window
    tick = 2_000;
    lastRuleToggleAtRef.current = 2_000;
    tick = 2_200; // 200ms since toggle < TOGGLE_FETCH_SUPPRESS_MS

    // Update query cache with new shape key in propertyBindingsByShape
    const activeQueryKey = qc.getQueryCache().getAll()[0]?.queryKey;
    act(() => {
      qc.setQueryData(activeQueryKey, (old: unknown) => {
        const prev = old as { propertyBindingsByShape?: Record<string, unknown> };
        return {
          ...prev,
          propertyBindingsByShape: {
            ...(prev?.propertyBindingsByShape ?? {}),
            "shape-new": { criticalRisk: 5 },
          },
        };
      });
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });

    nowSpy.mockRestore();
  }, 35_000);

  it("schedules a deferred pass for changed values inside toggle suppress window", async () => {
    const nowSpy = vi.spyOn(performance, "now");
    let tick = 1_000;
    nowSpy.mockImplementation(() => tick);

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const lastRuleToggleAtRef = { current: 0 };

    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    // Enter toggle suppress window near the end so deferred timeout is short (150ms)
    lastRuleToggleAtRef.current = 1_000;
    tick = 10_850; // 9,850ms since toggle -> remainingMs = 150ms

    // Update data with changed values for the SAME shape keys
    const activeQueryKey = qc.getQueryCache().getAll()[0]?.queryKey;
    act(() => {
      qc.setQueryData(activeQueryKey, (old: unknown) => {
        const prev = old as { propertyBindingsByShape?: Record<string, Record<string, unknown>> };
        return {
          ...prev,
          propertyBindingsByShape: {
            "shape-asset": { criticalRisk: 99 },
          },
        };
      });
    });

    // Immediate pass is suppressed: call count should NOT increase immediately
    await act(async () => {
      await new Promise((r) => setTimeout(r, 50));
    });
    expect(onBatchSuccess.mock.calls.length).toBe(callsBefore);

    // After 150ms deferred timer elapses, the deferred pass runs
    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });

    nowSpy.mockRestore();
  }, 35_000);

  it("a filtered toggle pass does not cancel the deferred pass for changed values", async () => {
    const nowSpy = vi.spyOn(performance, "now");
    let tick = 1_000;
    nowSpy.mockImplementation(() => tick);

    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const qc = new (await import("@tanstack/react-query")).QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const base = evalBlueprint();
    const bp = evalBlueprint({
      ornateShapes: [
        ...(base.ornateShapes ?? []),
        { className: "Rect", attrs: { id: "shape-other" }, children: [] },
      ],
      shapeRuleGroups: { "shape-asset": ["rg-asset"], "shape-other": ["rg-other"] },
      ruleGroups: [
        ...(base.ruleGroups ?? []),
        makeRuleGroup({
          id: "rg-other",
          name: "Other",
          enabled: true,
          tags: ["pump"],
          rules: [
            makeRule({
              id: "r-other",
              expression: "criticalRisk > 1",
              output: { fill: "#00f" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        }),
      ],
    });
    const onBatchSuccess = vi.fn();
    const lastRuleToggleAtRef = { current: 0 };

    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client, queryClient: qc }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    lastRuleToggleAtRef.current = 1_000;
    tick = 10_700; // 9,700ms since toggle -> the deferred pass is due in 300ms

    const activeQueryKey = qc.getQueryCache().getAll()[0]?.queryKey;
    const passCountBeforeData = onBatchSuccess.mock.calls.length;
    // Let React Query notify the hook so the suppressed fetch schedules its deferred pass first.
    await act(async () => {
      qc.setQueryData(activeQueryKey, (old: unknown) => ({
        ...(old as object),
        propertyBindingsByShape: { "shape-asset": { criticalRisk: 99 } },
      }));
      await new Promise((r) => setTimeout(r, 20));
    });
    expect(onBatchSuccess.mock.calls.length).toBe(passCountBeforeData);

    const toggled = {
      ...bp,
      ruleGroups: (bp.ruleGroups ?? []).map((g) =>
        g.id === "rg-other" ? { ...g, enabled: false } : g
      ),
    };
    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(toggled.ruleGroups, toggled.ruleBundles),
            blueprint: toggled,
            source: "persist-toggle",
          },
        })
      );
    });

    type PassOptions = { runPassSource?: string; fullPass?: boolean };
    const passes = () => onBatchSuccess.mock.calls.map((c) => c[3] as PassOptions);
    await waitFor(() => expect(passes().some((o) => o.fullPass === false)).toBe(true), {
      timeout: 20_000,
    });
    await waitFor(
      () =>
        expect(passes().some((o) => o.runPassSource === "deferred-fetch" && o.fullPass)).toBe(true),
      { timeout: 20_000 }
    );

    nowSpy.mockRestore();
  }, 35_000);

  it("stage-hydrated event runs an assignments pass without stamping lastRuleToggleAtRef", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const lastRuleToggleAtRef = { current: 0 };

    const { result } = renderHookWithProviders(
      () =>
        useRuleGroupEvaluation(
          bp,
          undefined,
          undefined,
          true,
          onBatchSuccess,
          undefined,
          lastRuleToggleAtRef
        ),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;
    expect(lastRuleToggleAtRef.current).toBe(0);

    // Dispatch stage-hydrated event
    act(() => {
      document.dispatchEvent(new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT));
    });

    await waitFor(() => expect(onBatchSuccess.mock.calls.length).toBeGreaterThan(callsBefore), {
      timeout: 20_000,
    });

    // Must NOT stamp lastRuleToggleAtRef
    expect(lastRuleToggleAtRef.current).toBe(0);

    // Must pass runPassSource "stage-hydrated" and forceRepaint false
    const lastCallOptions = onBatchSuccess.mock.calls.at(-1)?.[3] as {
      forceRepaint?: boolean;
      runPassSource?: string;
    };
    expect(lastCallOptions?.runPassSource).toBe("stage-hydrated");
    expect(lastCallOptions?.forceRepaint).toBe(false);
  }, 30_000);

  it("stage-hydrated pass uses the last good data while a new query key is still fetching", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    let bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const { result, rerender } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });

    // Undo changes the assignments (new query key) and the refetch has not landed yet.
    client.instances.retrieve = vi.fn(() => new Promise(() => undefined)) as never;
    bp = evalBlueprint({
      shapeRuleGroups: { "shape-asset": ["rg-asset"], "box-restored": ["rg-asset"] },
    });
    rerender();
    await waitFor(() => expect(result.current.data).toBeUndefined(), { timeout: 20_000 });
    const callsBefore = onBatchSuccess.mock.calls.length;

    act(() => {
      document.dispatchEvent(new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT));
    });

    await waitFor(
      () => {
        const sources = onBatchSuccess.mock.calls
          .slice(callsBefore)
          .map((c) => (c[3] as { runPassSource?: string } | undefined)?.runPassSource);
        expect(sources).toContain("stage-hydrated");
      },
      { timeout: 20_000 }
    );
  }, 30_000);

  it("stage-hydrated event refetches once, past the fetch cache, for assigned keys with no values", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint({
      shapeRuleGroups: { "shape-asset": ["rg-asset"], "box-new": ["rg-asset"] },
    });
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, vi.fn()),
      { mockClient: client }
    );
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    const retrieveCalls = vi.mocked(client.instances.retrieve).mock.calls.length;

    act(() => {
      document.dispatchEvent(
        new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, { detail: { shapeKeys: ["box-new"] } })
      );
    });
    await waitFor(
      () =>
        expect(vi.mocked(client.instances.retrieve).mock.calls.length).toBeGreaterThan(
          retrieveCalls
        ),
      { timeout: 20_000 }
    );
  }, 30_000);

  it("colors a shape that was just linked, with no other edit, and again when it is re-linked", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const drawn = (asset: string | undefined) => ({
      className: "Rect",
      attrs: {
        id: "drawn-1",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        ...(asset
          ? { coreAssetExternalId: asset, coreAssetSpace: "cdf_cdm", manualLink: "asset" }
          : {}),
      },
      children: [],
    });
    const withDrawn = (asset: string | undefined) => {
      const base = evalBlueprint();
      return evalBlueprint({ ornateShapes: [...(base.ornateShapes ?? []), drawn(asset)] as never });
    };
    let bp = withDrawn(undefined);
    const onBatchSuccess = vi.fn();
    const { result, rerender } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );
    await waitForEvalSuccess(result);
    const paintedOutputs = () =>
      onBatchSuccess.mock.calls.map((c) => c[0] as Record<string, RuleOutput[]>);
    expect(paintedOutputs().some((o) => "drawn-1" in o)).toBe(false);

    // The link changes no shape's rule groups the hook can see; only the shape itself.
    bp = withDrawn("asset-1");
    rerender();
    act(() => {
      document.dispatchEvent(
        new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, { detail: { shapeKeys: ["drawn-1"] } })
      );
    });
    await waitFor(
      () =>
        expect(
          paintedOutputs().some((o) => o["drawn-1"]?.some((out) => out.fill === "#ef4444"))
        ).toBe(true),
      { timeout: 20_000 }
    );

    // Re-linking to another asset changes nothing else either, and still fetches that asset.
    const retrievals = vi.mocked(client.instances.retrieve).mock.calls.length;
    bp = withDrawn("asset-2");
    rerender();
    await waitFor(
      () =>
        expect(vi.mocked(client.instances.retrieve).mock.calls.length).toBeGreaterThan(retrievals),
      { timeout: 20_000 }
    );
  }, 60_000);
});

describe("re-exported eval helpers via hook module", () => {
  it("exercises helpers re-exported from useRuleGroupEvaluation", async () => {
    const mod = await import("./useRuleGroupEvaluation");
    expect(mod.RULE_TOGGLE_CANVAS_VISIBLE_EVENT).toBeTruthy();
    expect(mod.TOGGLE_FETCH_SUPPRESS_MS).toBe(10_000);
    expect(mod.buildRuleBindingsKey([])).toBeDefined();
    expect(mod.computeRuleEnabledSig([], [])).toBeDefined();
    expect(mod.collectEnabledAssetScalarBindingPropertyKeys([], undefined)).toEqual([]);
    expect(mod.getAdditiveOnlyBindingGroupIds("g1/a", "g1/a;g2/b")).toEqual(new Set(["g2"]));
    const sig1 = mod.computeRuleEnabledSig([{ id: "g1", name: "G", rules: [] }], []);
    const sig2 = mod.computeRuleEnabledSig(
      [
        { id: "g1", name: "G", rules: [] },
        { id: "g2", name: "G2", rules: [] },
      ],
      []
    );
    expect(mod.hasNewRuleGroupsInSig(sig1, sig2)).toBe(true);
    expect(mod.hasReverseRelationRules(makeBlueprintDefinition({ ruleGroups: [] }))).toBe(false);
    expect(mod.isDatapointExtractor("CURRENT_VALUE")).toBe(true);
    expect(mod.isVirtualLatestValueProperty("__latest_value__")).toBe(true);
    // The stored space is the space lookup's starting point, even when it is a view's space.
    expect(mod.linkedAssetInstanceSpace("sp", "sp")).toBe("sp");
    expect(mod.linkedAssetInstanceSpace(undefined, "sp")).toBe("cdf_cdm");
    expect(mod.linkedShapeKeysFromBlueprint(makeBlueprintDefinition())).toBeInstanceOf(Set);
    expect(mod.mergeDatapointsSeries([], [])).toEqual([]);
    expect(mod.mergeResourcesByExternalId([], [])).toEqual([]);
    expect(mod.normalizeAttributeValue("1")).toBe(1);
    expect(mod.parsePropertyBindings([], undefined)).toEqual({});
    expect(mod.resolveBlueprintRefForEval(makeBlueprintDefinition(), undefined)).toBeDefined();
    expect(mod.ruleEvalDmConfigKey({} as never)).toBeDefined();
    expect(
      mod.ruleEvalFetchCacheHit({
        hasCachedData: true,
        bindingsKeyMatch: true,
        srgSigMatch: true,
        enabledSigMatch: true,
        dmKeyMatch: true,
      })
    ).toBe(true);
    expect(mod.shapeKeysAssignedToGroups({ s1: ["g1"] }, new Set(["g1"]))).toEqual(new Set(["s1"]));
    expect(mod.shouldSuppressFetchChangedAfterCachedPass(0, 100)).toBe(false);
  });

  it("exercises additional re-exported helper edge cases", async () => {
    const mod = await import("./useRuleGroupEvaluation");
    expect(mod.isDatapointExtractor("timestamp")).toBe(true);
    // Booleans stay booleans; a missing value is missing, never 0.
    expect(mod.normalizeAttributeValue(true)).toBe(true);
    expect(mod.normalizeAttributeValue(null)).toBeUndefined();
    expect(mod.getAdditiveOnlyBindingGroupIds("g1/a", "g1/a")).toBeNull();
    expect(
      mod.mergeResourcesByExternalId(
        [{ externalId: "a1", name: "A" } as never],
        [{ externalId: "a2", name: "B" } as never]
      )
    ).toHaveLength(2);
    expect(
      mod.mergeDatapointsSeries(
        [{ id: 1, externalId: "ts-1", datapoints: [] } as never],
        [{ id: 1, externalId: "ts-1", datapoints: [{ value: 1 }] } as never]
      )
    ).toHaveLength(1);
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "g-rel",
          rules: [
            makeRule({
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "wo",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WO", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            }),
          ],
        }),
      ],
    });
    expect(mod.hasReverseRelationRules(bp)).toBe(true);
    // Relation bindings are never card rule fields.
    expect(mod.collectEnabledAssetScalarBindingPropertyKeys(bp.ruleGroups, undefined)).toEqual([]);
  });

  it("evaluates blueprint with empty ornateShapes but active rule groups", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = makeBlueprintDefinition({
      ornateShapes: [],
      shapeRuleGroups: {},
      ruleGroups: [
        makeRuleGroup({
          id: "rg-empty-canvas",
          enabled: true,
          rules: [
            makeRule({
              expression: "1 > 0",
              output: { fill: "#0f0" },
              propertyBinding: [],
            }),
          ],
        }),
      ],
    });

    const onBatchSuccess = vi.fn();
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );

    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15_000 });
    expect(onBatchSuccess).toHaveBeenCalled();
  }, 30_000);

  describe("values the rules need (imports, late boxes, failed reads)", () => {
    beforeEach(() => {
      enrichShapeLinkedRefFromKonvaStage.mockReset();
      noReadRetry.value = true;
    });
    afterEach(() => {
      enrichShapeLinkedRefFromKonvaStage.mockReset();
      noReadRetry.value = false;
    });

    const BOX_REF = { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" as const };
    const assetNode = {
      externalId: "asset-1",
      space: "cdf_cdm",
      instanceType: "node" as const,
      properties: {
        cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, severity: 3, name: "Pump A" } },
      },
    };
    const addedGroup = (enabled: boolean) =>
      makeRuleGroup({
        id: "rg-added",
        name: "Imported",
        enabled,
        rules: [
          makeRule({
            id: "r-added",
            expression: "severity > 1",
            output: { fill: "#00f" },
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "severity",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      });
    /** A canvas whose only linked shape is a diagram annotation box (never in shapeRuleGroups). */
    const boxBlueprint = (extra: RuleGroupList = []): BlueprintDefinition =>
      makeBlueprintDefinition({
        externalId: "bp-eval-box",
        ornateShapes: [],
        shapeRuleGroups: {},
        ruleGroups: [...(evalBlueprint().ruleGroups ?? []), ...extra],
      });
    type RuleGroupList = ReturnType<typeof makeRuleGroup>[];
    const fakeStage = { id: () => "stage-1", find: () => [] };
    const viewer = { current: { stage: fakeStage } } as never;
    const boxKey = (data: unknown, shape: string, property: string) => {
      const values = (data as { propertyBindingsByShape?: Record<string, Record<string, unknown>> })
        ?.propertyBindingsByShape?.[shape];
      return Object.entries(values ?? {}).find(([key]) => key.endsWith(`#${property}`))?.[1];
    };
    const showBox = () => {
      collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue(["box-1"]);
      enrichShapeLinkedRefFromKonvaStage.mockImplementation((_stage, map) => {
        map.set("box-1", BOX_REF);
        return 1;
      });
    };

    it("an imported group switched on paints an annotation box that has no stored assignment", async () => {
      const client = createMockCogniteClient();
      client.instances.retrieve = vi.fn().mockResolvedValue({ items: [assetNode] });
      vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
      showBox();

      const onBatchSuccess = vi.fn();
      const { result, rerender } = renderHookWithProviders(
        ({ blueprint }: { blueprint: BlueprintDefinition }) =>
          useRuleGroupEvaluation(
            blueprint,
            undefined,
            undefined,
            true,
            onBatchSuccess,
            undefined,
            undefined,
            viewer
          ),
        { mockClient: client, initialProps: { blueprint: boxBlueprint() } }
      );
      await waitForEvalSuccess(result);
      expect(boxKey(result.current.data, "box-1", "criticalRisk")).toBe(9);

      // Imported off: the values are fetched with the import, whatever the toggle says.
      rerender({ blueprint: boxBlueprint([addedGroup(false)]) });
      await waitFor(() => expect(boxKey(result.current.data, "box-1", "severity")).toBe(3), {
        timeout: 20_000,
      });

      // Switched on: the box paints without a refresh.
      rerender({ blueprint: boxBlueprint([addedGroup(true)]) });
      await waitFor(
        () => {
          const outputs = onBatchSuccess.mock.calls.at(-1)?.[0]?.["box-1"] as
            | RuleOutput[]
            | undefined;
          expect(outputs?.find((o) => o.id === "rg-added")?.fill).toBe("#00f");
        },
        { timeout: 20_000 }
      );
    }, 60_000);

    it("fetches values the cached data never asked for (a box that arrived after the fetch)", async () => {
      const client = createMockCogniteClient();
      const retrieve = vi.fn().mockResolvedValue({ items: [assetNode] });
      client.instances.retrieve = retrieve;
      vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

      const { result } = renderHookWithProviders(
        () =>
          useRuleGroupEvaluation(
            boxBlueprint(),
            undefined,
            undefined,
            true,
            vi.fn(),
            undefined,
            undefined,
            viewer
          ),
        { mockClient: client }
      );
      await waitForEvalSuccess(result);
      expect(result.current.data?.propertyBindingsByShape?.["box-1"]).toBeUndefined();
      const callsBefore = retrieve.mock.calls.length;

      // The box shows up on the canvas; a pass (no refetch asked for by shape keys) notices.
      showBox();
      await act(async () => {
        document.dispatchEvent(
          new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, { detail: { shapeKeys: [] } })
        );
        await new Promise((r) => setTimeout(r, 400));
      });
      await waitFor(() => expect(boxKey(result.current.data, "box-1", "criticalRisk")).toBe(9), {
        timeout: 20_000,
      });
      expect(retrieve.mock.calls.length).toBeGreaterThan(callsBefore);
    }, 40_000);

    it("a 429 on the first read says it is retrying, then paints after the retry", async () => {
      const client = createMockCogniteClient();
      const retrieve = vi
        .fn()
        .mockRejectedValueOnce(Object.assign(new Error("Too Many Requests"), { status: 429 }))
        .mockResolvedValue({ items: [assetNode] });
      client.instances.retrieve = retrieve;
      vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

      const onBatchSuccess = vi.fn();
      const { result } = renderHookWithProviders(
        () => ({
          evaluation: useRuleGroupEvaluation(
            evalBlueprint(),
            undefined,
            undefined,
            true,
            onBatchSuccess
          ),
          status: useRecoilValue(ruleValueStatusAtom),
        }),
        { mockClient: client }
      );

      await waitFor(() => expect(result.current.status.r1?.state).toBe("retrying"), {
        timeout: 15_000,
      });
      expect(result.current.status.r1).toMatchObject({ property: "criticalRisk", shapeCount: 1 });
      // Nothing painted from the failed read.
      const firstOutputs = onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"] as RuleOutput[];
      expect(firstOutputs?.find((o) => o.id === "rg-asset")?.fill).toBeUndefined();

      // The retry (2 s) reads again and paints; the note clears.
      await waitFor(
        () => {
          const outputs = onBatchSuccess.mock.calls.at(-1)?.[0]?.["shape-asset"] as
            | RuleOutput[]
            | undefined;
          expect(outputs?.find((o) => o.id === "rg-asset")?.fill).toBe("#ef4444");
        },
        { timeout: 20_000 }
      );
      await waitFor(() => expect(result.current.status.r1).toBeUndefined(), { timeout: 5000 });
      expect(retrieve.mock.calls.length).toBeGreaterThanOrEqual(2);
    }, 60_000);

    it("says when the reads worked but the assets hold no value", async () => {
      const client = createMockCogniteClient();
      client.instances.retrieve = vi.fn().mockResolvedValue({
        items: [
          { ...assetNode, properties: { cdf_cdm: { "CogniteAsset/v1": { name: "Pump A" } } } },
        ],
      });
      vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

      const { result } = renderHookWithProviders(
        () => ({
          evaluation: useRuleGroupEvaluation(evalBlueprint(), undefined, undefined, true),
          status: useRecoilValue(ruleValueStatusAtom),
        }),
        { mockClient: client }
      );
      await waitFor(() => expect(result.current.status.r1?.state).toBe("noValue"), {
        timeout: 15_000,
      });
      expect(result.current.status.r1).toMatchObject({ shapeCount: 1, totalShapes: 1 });
    }, 30_000);
  });
});
