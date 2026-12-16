/**
 * REGRESSION: linking a shape to an asset did not run the active rule until the rule was toggled.
 *
 * Root cause: the evaluation only refetched shapes it could see as linked in its own blueprint
 * copy, which still lags the canvas right after a link, and force-refetched a shape at most once.
 * LOCK: a link change (link, relink, unlink) carries the live canvas link in the stage-hydrated
 * event; evaluation refetches from that, even when its blueprint is stale and the shape was
 * fetched before, and the rule colours appear (or clear) without any toggle.
 */
import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";

import {
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  useRuleGroupEvaluation,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation";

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

type LatestRequest = { instanceId?: { space: string; externalId: string } };

/**
 * `datapoints.retrieveLatest` at the SDK boundary: rule evaluation reads latest values through the
 * shared cache (`readLatestThroughCache` -> `readLatestDatapoints`), by node. `values` answers by
 * series externalId; series it has no value for are left out (as `ignoreUnknownIds` does).
 */
const retrieveLatest = vi.fn();
function answerLatest(values: Record<string, number>, delayMs = 0) {
  retrieveLatest.mockImplementation(async (items: LatestRequest[]) => {
    if (delayMs > 0) await new Promise((r) => setTimeout(r, delayMs));
    return items.flatMap((item) => {
      const value = item.instanceId ? values[item.instanceId.externalId] : undefined;
      return value === undefined
        ? []
        : [
            {
              instanceId: item.instanceId,
              isString: false,
              datapoints: [{ timestamp: new Date(), value }],
            },
          ];
    });
  });
}
/** The series externalIds every `retrieveLatest` call since `from` asked for, per call. */
const latestRequestsSince = (from: number) =>
  retrieveLatest.mock.calls
    .slice(from)
    .map(([items]) =>
      (items as LatestRequest[]).map((item) => item.instanceId?.externalId ?? "(classic id)")
    );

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
const blueprintWith = (asset: string | undefined) =>
  evalBlueprint({
    ornateShapes: [...(evalBlueprint().ornateShapes ?? []), drawn(asset)] as never,
  });

const linkEvent = (link: { resourceType: "asset"; externalId: string; space: string } | null) =>
  new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, {
    detail: { shapeKeys: ["drawn-1"], linkChanges: { "drawn-1": link } },
  });

describe("linking a shape runs the active rule without a toggle", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    appConfigIsLoading.value = false;
    pendingRuleGraphSnapshotRef.current = null;
    collectAssetDrawingShapeKeysFromStage.mockReturnValue([]);
    collectDiagramAnnotationDrawingShapeKeysFromStage.mockReturnValue([]);
    enrichShapeLinkedRefFromKonvaStage.mockReturnValue(0);
    hydrateRelationRefsFromQueryCache.mockReturnValue(false);
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", properties: { criticalRisk: 9 } }]);
    retrieveTimeSeries.mockResolvedValue([]);
    resolveAssetInstanceSpacesViaViewList.mockResolvedValue(new Map([["asset-1", "cdf_cdm"]]));
    resolveAssetInstanceSpacesAcrossCandidateViews.mockImplementation(async (sdk, ids, views) => {
      if (views.length === 0 || ids.length === 0) return new Map();
      return resolveAssetInstanceSpacesViaViewList(sdk, ids, views[0]);
    });
    answerLatest({});
  });

  const setup = () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    client.datapoints.retrieveLatest = retrieveLatest as never;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    return client;
  };
  const fillOf = (calls: unknown[][], key: string) =>
    calls.map((c) => (c[0] as Record<string, RuleOutput[]>)[key]?.find((o) => o.fill)?.fill);

  it("paints a freshly linked shape while the hook's blueprint is still the pre-link one", async () => {
    const client = setup();
    const onBatchSuccess = vi.fn();
    const bp = blueprintWith(undefined);
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );
    await waitForEvalSuccess(result);
    expect(fillOf(onBatchSuccess.mock.calls, "drawn-1")).not.toContain("#ef4444");
    const retrievals = vi.mocked(client.instances.retrieve).mock.calls.length;

    // No rerender: the blueprint prop never learns about the link, as with Recoil lag.
    act(() => {
      document.dispatchEvent(
        linkEvent({ resourceType: "asset", externalId: "asset-1", space: "cdf_cdm" })
      );
    });
    await waitFor(() => expect(fillOf(onBatchSuccess.mock.calls, "drawn-1")).toContain("#ef4444"), {
      timeout: 20_000,
    });
    // The shape already paints from the values of the shape on the same asset; the refetch that
    // confirms them still follows.
    await waitFor(
      () =>
        expect(vi.mocked(client.instances.retrieve).mock.calls.length).toBeGreaterThan(retrievals),
      { timeout: 20_000 }
    );
  }, 60_000);

  it("fetches again when the shape is relinked to another asset, and clears when unlinked", async () => {
    const client = setup();
    const onBatchSuccess = vi.fn();
    const bp = blueprintWith(undefined);
    const { result } = renderHookWithProviders(
      () => useRuleGroupEvaluation(bp, undefined, undefined, true, onBatchSuccess),
      { mockClient: client }
    );
    await waitForEvalSuccess(result);

    act(() => {
      document.dispatchEvent(
        linkEvent({ resourceType: "asset", externalId: "asset-1", space: "cdf_cdm" })
      );
    });
    await waitFor(() => expect(fillOf(onBatchSuccess.mock.calls, "drawn-1")).toContain("#ef4444"), {
      timeout: 20_000,
    });

    // The shape was already refetched once; a second link change must not be swallowed.
    const retrievals = vi.mocked(client.instances.retrieve).mock.calls.length;
    act(() => {
      document.dispatchEvent(
        linkEvent({ resourceType: "asset", externalId: "asset-2", space: "cdf_cdm" })
      );
    });
    await waitFor(
      () =>
        expect(vi.mocked(client.instances.retrieve).mock.calls.length).toBeGreaterThan(retrievals),
      { timeout: 20_000 }
    );

    const before = onBatchSuccess.mock.calls.length;
    act(() => {
      document.dispatchEvent(linkEvent(null));
    });
    await waitFor(
      () => {
        const later = onBatchSuccess.mock.calls.slice(before);
        expect(later.length).toBeGreaterThan(0);
        expect(fillOf(later, "drawn-1").at(-1)).toBeUndefined();
      },
      { timeout: 20_000 }
    );
  }, 60_000);

  describe("time series links", () => {
    const TS = "SITE_A.L4.CO.CDS7L840";
    /** Blueprint.tsx holds the results of a pass with more shapes than this back for seconds. */
    const LARGE_PASS_KEYS = 150;
    const tsGroup = makeRuleGroup({
      id: "rg-ts",
      name: "Above max",
      enabled: true,
      tags: [TS],
      rules: [
        makeRule({
          id: "ts-r1",
          expression: "latest_value > 85",
          output: { fill: "#22c55e" },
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
    });
    const fillers = Array.from({ length: 200 }, (_, i) => ({
      className: "Rect",
      attrs: { id: `filler-${i}`, type: "RECT", name: "drawing", userGenerated: true },
      children: [],
    }));
    const tsDrawn = (linked: boolean) => ({
      className: "Rect",
      attrs: {
        id: "drawn-1",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        ...(linked
          ? {
              coreTimeseriesExternalId: TS,
              coreTimeseriesSpace: "cdf_cdm",
              manualLink: "timeseries",
            }
          : {}),
      },
      children: [],
    });
    /** `srg`: the blueprint holds the new shapeRuleGroups; `linked`: its shapes carry the link. */
    const tsBlueprint = (linked: boolean, srg: boolean) =>
      evalBlueprint({
        ornateShapes: [
          ...(evalBlueprint().ornateShapes ?? []),
          ...fillers,
          tsDrawn(linked),
        ] as never,
        ruleGroups: [...(evalBlueprint().ruleGroups ?? []), tsGroup],
        shapeRuleGroups: {
          "shape-asset": ["rg-asset"],
          ...Object.fromEntries(fillers.map((f) => [f.attrs.id, ["rg-asset"]])),
          ...(srg ? { "drawn-1": ["rg-ts"] } : {}),
        },
      });
    const tsEvent = (linked: boolean) =>
      new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, {
        detail: {
          shapeKeys: ["drawn-1"],
          linkChanges: {
            "drawn-1": linked
              ? { resourceType: "timeseries", externalId: TS, space: "cdf_cdm" }
              : null,
          },
        },
      });

    beforeEach(() => {
      answerLatest({ [TS]: 90 });
    });

    /** Stands in for Blueprint.tsx: a large pass is held back, a small one commits right away. */
    const mountHook = () => {
      const client = setup();
      const committed: Record<string, RuleOutput[]>[] = [];
      /** What every pass, held back or not, handed to Blueprint for the new shape. */
      const seen: RuleOutput[][] = [];
      const onBatchSuccess = (
        outputs: Record<string, RuleOutput[]>,
        scheduleSidebarPublish?: () => void
      ) => {
        if (outputs["drawn-1"]) seen.push(outputs["drawn-1"]);
        if (Object.keys(outputs).length > LARGE_PASS_KEYS) return;
        committed.push(outputs);
        if (scheduleSidebarPublish) setTimeout(scheduleSidebarPublish, 0);
      };
      const hook = renderHookWithProviders(
        ({ bp }: { bp: BlueprintDefinition }) => {
          const query = useRuleGroupEvaluation(
            bp,
            undefined,
            undefined,
            true,
            onBatchSuccess,
            { current: 0 },
            { current: 0 }
          );
          return { query, rows: useRecoilValue(latestRuleEvaluationAtom) };
        },
        { mockClient: client, initialProps: { bp: tsBlueprint(false, false) } }
      );
      return { ...hook, committed, seen, client };
    };
    const sidebarFill = (rows: { shapeKey: string; output: RuleOutput[] }[] | undefined) =>
      rows?.find((r) => r.shapeKey === "drawn-1")?.output.find((o) => o.fill)?.fill;
    /** The rule that fired for the new shape: what the Inspector prints under the group name. */
    const firedRuleId = (rows: { shapeKey: string; output: RuleOutput[] }[] | undefined) =>
      rows?.find((r) => r.shapeKey === "drawn-1")?.output.find((o) => o.expression)?.expression
        ? "ts-r1"
        : undefined;
    const committedFill = (committed: Record<string, RuleOutput[]>[]) =>
      committed.map((c) => c["drawn-1"]?.find((o) => o.fill)?.fill).filter(Boolean);

    it.each([
      ["the blueprint updates a render after the event, shapes still unlinked", "late"],
      ["the blueprint updates right after the event with the link saved", "sync"],
    ])(
      "publishes the rule result for the new shape when %s",
      async (_label, mode) => {
        const { result, rerender, committed } = mountHook();
        await waitFor(() => expect(result.current.query.isSuccess).toBe(true), { timeout: 20_000 });
        await act(async () => {
          await new Promise((r) => setTimeout(r, 300));
        });
        expect(sidebarFill(result.current.rows)).toBeUndefined();

        // The real order: link event first, the blueprint with the new shapeRuleGroups after.
        act(() => {
          document.dispatchEvent(tsEvent(true));
        });
        if (mode === "late") {
          await act(async () => {
            await new Promise((r) => setTimeout(r, 400));
          });
        }
        rerender({ bp: tsBlueprint(mode === "sync", true) });

        await waitFor(() => expect(sidebarFill(result.current.rows)).toBe("#22c55e"), {
          timeout: 8000,
        });
        expect(committedFill(committed)).toContain("#22c55e");
      },
      60_000
    );

    it("publishes the FIRED rule when the refetch with the new datapoints lands after the blueprint", async () => {
      // The real timing: the link event, then a blueprint with the new shapeRuleGroups while the
      // refetch that carries the new time series' datapoints is still in flight.
      answerLatest({ [TS]: 90 }, 1200);
      const { result, rerender, committed, seen, client } = mountHook();
      await waitFor(() => expect(result.current.query.isSuccess).toBe(true), { timeout: 20_000 });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 300));
      });
      // Full passes on a big blueprint yield to the main thread between chunks, for a while.
      const scheduler = (globalThis as { scheduler?: unknown }).scheduler;
      (globalThis as { scheduler?: unknown }).scheduler = {
        yield: () => new Promise<void>((r) => setTimeout(r, 900)),
      };
      onTestFinished(() => {
        (globalThis as { scheduler?: unknown }).scheduler = scheduler;
      });
      // The forced refetch (old blueprint) is slow, so its pass runs after the blueprint arrived.
      const retrieve = vi.mocked(client.instances.retrieve);
      const retrieveNow = retrieve.getMockImplementation();
      retrieve.mockImplementation(async (...args: Parameters<typeof retrieve>) => {
        await new Promise((r) => setTimeout(r, 700));
        return (retrieveNow as typeof retrieve)(...args);
      });
      act(() => {
        document.dispatchEvent(tsEvent(true));
      });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 250));
      });
      rerender({ bp: tsBlueprint(true, true) });

      await waitFor(() => expect(firedRuleId(result.current.rows)).toBe("ts-r1"), {
        timeout: 8000,
      });
      // Held-back full passes must not put an unfired row back later.
      await act(async () => {
        await new Promise((r) => setTimeout(r, 5000));
      });
      expect(firedRuleId(result.current.rows)).toBe("ts-r1");
      expect(committedFill(committed)).toContain("#22c55e");
      // No pass with the pre-link data may publish the group without its fired rule.
      expect(seen.length).toBeGreaterThan(0);
      expect(seen.filter((o) => !o.some((x) => x.expression))).toEqual([]);
    }, 60_000);

    it("clears the result when the time series link is removed", async () => {
      const { result, rerender, committed } = mountHook();
      await waitFor(() => expect(result.current.query.isSuccess).toBe(true), { timeout: 20_000 });
      act(() => {
        document.dispatchEvent(tsEvent(true));
      });
      rerender({ bp: tsBlueprint(true, true) });
      await waitFor(() => expect(sidebarFill(result.current.rows)).toBe("#22c55e"), {
        timeout: 8000,
      });

      const before = committed.length;
      act(() => {
        document.dispatchEvent(tsEvent(false));
      });
      rerender({ bp: tsBlueprint(false, false) });
      await waitFor(() => expect(sidebarFill(result.current.rows)).toBeUndefined(), {
        timeout: 8000,
      });
      expect(committed.length).toBeGreaterThan(before);
    }, 60_000);

    it("publishes the rule result for a new asset link on a large blueprint too", async () => {
      const { result, rerender } = mountHook();
      await waitFor(() => expect(result.current.query.isSuccess).toBe(true), { timeout: 20_000 });
      act(() => {
        document.dispatchEvent(
          linkEvent({ resourceType: "asset", externalId: "asset-1", space: "cdf_cdm" })
        );
      });
      const linked = tsBlueprint(false, false);
      rerender({
        bp: {
          ...linked,
          ornateShapes: [...(linked.ornateShapes ?? []).slice(0, -1), drawn("asset-1")] as never,
          shapeRuleGroups: { ...linked.shapeRuleGroups, "drawn-1": ["rg-asset"] },
        },
      });
      await waitFor(() => expect(sidebarFill(result.current.rows)).toBe("#ef4444"), {
        timeout: 8000,
      });
    }, 60_000);

    it("does not fetch for unrelated shapes when a time series is linked", async () => {
      const { result, rerender, client } = mountHook();
      await waitFor(() => expect(result.current.query.isSuccess).toBe(true), { timeout: 20_000 });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 300));
      });
      const assetRetrievals = vi.mocked(client.instances.retrieve).mock.calls.length;
      const latestFetchesBefore = retrieveLatest.mock.calls.length;
      act(() => {
        document.dispatchEvent(tsEvent(true));
      });
      rerender({ bp: tsBlueprint(true, true) });
      await waitFor(() => expect(sidebarFill(result.current.rows)).toBe("#22c55e"), {
        timeout: 8000,
      });
      // Counted from the link on: work a previous test left behind can still land on the shared mock.
      const linkFetches = latestRequestsSince(latestFetchesBefore);
      expect(linkFetches.length).toBeGreaterThanOrEqual(1);
      for (const requested of linkFetches) expect(requested).toEqual([TS]);
      expect(vi.mocked(client.instances.retrieve).mock.calls.length - assetRetrievals).toBeLessThan(
        3
      );
    }, 60_000);
  });
});
