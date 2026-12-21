import { ruleValueStatusAtom } from "@/Blueprint/RuleGroupDrawer/rule-value-status";
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { useRuleGroupEvaluation } from "./useRuleGroupEvaluation";
import { RULE_EVAL_STAGE_HYDRATED_EVENT } from "./useRuleGroupEvaluation.lib";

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
    renderHookWithProviders(() => useRuleGroupEvaluation(bp, true, onBatchSuccess), {
      mockClient: client,
    });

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
    renderHookWithProviders(() => useRuleGroupEvaluation(bp, true, onBatchSuccess), {
      mockClient: client,
    });

    await waitFor(() => expect(onBatchSuccess).toHaveBeenCalled(), { timeout: 20_000 });
    expect(onBatchSuccess.mock.calls[0]?.[0]?.["shape-asset"]).toBeDefined();
  }, 30_000);

  it("stage-hydrated event runs an assignments pass without stamping lastRuleToggleAtRef", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const bp = evalBlueprint();
    const onBatchSuccess = vi.fn();
    const lastRuleToggleAtRef = { current: 0 };

    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, true, onBatchSuccess, undefined, lastRuleToggleAtRef),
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
      () => useRuleGroupEvaluation(bp, true, onBatchSuccess),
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
    const { result } = renderHookWithProviders(() => useRuleGroupEvaluation(bp, true, vi.fn()), {
      mockClient: client,
    });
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
      () => useRuleGroupEvaluation(bp, true, onBatchSuccess),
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
          useRuleGroupEvaluation(blueprint, true, onBatchSuccess, undefined, undefined, viewer),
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
        () => useRuleGroupEvaluation(boxBlueprint(), true, vi.fn(), undefined, undefined, viewer),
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
          evaluation: useRuleGroupEvaluation(evalBlueprint(), true, onBatchSuccess),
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
          evaluation: useRuleGroupEvaluation(evalBlueprint(), true),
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
