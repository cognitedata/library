/**
 * REGRESSION: the paint a freshly linked shape gets from values already on screen (a "seed") went
 * away before its own fetch landed: when the blueprint caught up first (colour, blank, colour),
 * when the 10 s wait ended with a slow fetch, and it could paint "rule not fired" for properties
 * the donor shape never fetched. Seeds end with the confirming fetch or with the link itself.
 *
 * Original bug this builds on: a shape linked to an asset that is already part of a colored rule
 * waited for a full refetch before it colored.
 *
 * Root cause: the link only asked for a refetch of every linked shape, and the pass for the new
 * shape waited for that fetch and for the blueprint to carry the new rule groups.
 * LOCK: the link event carries the shape's rule groups; a link to an asset another shape already
 * uses paints from that shape's loaded values right away, with the fetch still pending and the
 * blueprint still the pre-link one, and later passes keep it. A link to an asset nothing else on
 * the blueprint uses still waits for its own fetch.
 */
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useRuleGroupEvaluation } from "@/Blueprint/Blueprint/useRuleGroupEvaluation";
import { RULE_EVAL_STAGE_HYDRATED_EVENT } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";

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
      isLoading: false,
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

const RED = "#ef4444";

let blueprintCounter = 0;
let lastExternalId = "";

/** Each call is a new blueprint id (module-level fetch state is keyed by it); `same` reuses the last. */
function evalBlueprint(same = false): BlueprintDefinition {
  if (!same) lastExternalId = `bp-instant-link-${++blueprintCounter}`;
  return makeBlueprintDefinition({
    externalId: lastExternalId,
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
      {
        className: "Rect",
        attrs: { id: "drawn-1", type: "RECT", name: "drawing", userGenerated: true },
        children: [],
      },
    ] as never,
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
            output: { fill: RED },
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
}

const linkEvent = (assetId: string) =>
  new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, {
    detail: {
      shapeKeys: ["drawn-1"],
      linkChanges: { "drawn-1": { resourceType: "asset", externalId: assetId, space: "cdf_cdm" } },
      ruleGroupsByShape: { "drawn-1": ["rg-asset"] },
    },
  });

const fillsOf = (calls: unknown[][]) =>
  calls
    .map((c) => (c[0] as Record<string, RuleOutput[]>)["drawn-1"]?.find((o) => o.fill)?.fill)
    .filter(Boolean);

describe("a link to an asset already on the blueprint colors at once", () => {
  beforeEach(() => {
    vi.clearAllMocks();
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
  });

  /** Loads the blueprint, then makes every later fetch hang so only the seed can paint. */
  async function mountThenHangFetches(initial?: BlueprintDefinition) {
    const client = createMockCogniteClient();
    client.instances.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          externalId: "asset-1",
          space: "cdf_cdm",
          instanceType: "node" as const,
          properties: { cdf_cdm: { "CogniteAsset/v1": { criticalRisk: 9, name: "Pump A" } } },
        },
      ],
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    const onBatchSuccess = vi.fn();
    const { result, rerender } = renderHookWithProviders(
      ({ bp }: { bp: BlueprintDefinition }) => useRuleGroupEvaluation(bp, true, onBatchSuccess),
      { mockClient: client, initialProps: { bp: initial ?? evalBlueprint() } }
    );
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 20_000 });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 200));
    });
    expect(fillsOf(onBatchSuccess.mock.calls)).toEqual([]);
    client.instances.retrieve = vi.fn(() => new Promise(() => {})) as never;
    return { onBatchSuccess, result, rerender, client };
  }

  /** The blueprint prop once the link has been saved into it. */
  function caughtUpBlueprint(): BlueprintDefinition {
    const bp = evalBlueprint(true);
    const shapes = bp.ornateShapes as unknown as { attrs: Record<string, unknown> }[];
    shapes[1].attrs = {
      ...shapes[1].attrs,
      coreAssetExternalId: "asset-1",
      coreAssetSpace: "cdf_cdm",
    };
    return { ...bp, shapeRuleGroups: { ...bp.shapeRuleGroups, "drawn-1": ["rg-asset"] } };
  }

  /** Every publish for the shape after its first fill: none may be blank. */
  const publishesForShape = (calls: unknown[][]) =>
    calls
      .map((c) => (c[0] as Record<string, RuleOutput[]>)["drawn-1"])
      .filter((o): o is RuleOutput[] => o !== undefined);

  it("keeps the paint when the blueprint catches up before the fetch lands", async () => {
    const { onBatchSuccess, rerender, client } = await mountThenHangFetches();

    act(() => {
      document.dispatchEvent(linkEvent("asset-1"));
    });
    await waitFor(() => expect(fillsOf(onBatchSuccess.mock.calls)).toContain(RED), {
      timeout: 1000,
    });
    const painted = onBatchSuccess.mock.calls.length;

    // The blueprint now carries the link; the refetch starts (and drops the link override) but
    // its data never lands.
    rerender({ bp: caughtUpBlueprint() });
    await waitFor(() => expect(client.instances.retrieve).toHaveBeenCalled(), { timeout: 3000 });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 1500));
    });

    const after = publishesForShape(onBatchSuccess.mock.calls.slice(painted));
    expect(after.length).toBeGreaterThan(0);
    for (const outputs of after) expect(outputs.some((o) => o.fill)).toBe(true);
  }, 60_000);

  it("keeps the paint when the wait for the fetch times out", async () => {
    const { onBatchSuccess } = await mountThenHangFetches();

    act(() => {
      document.dispatchEvent(linkEvent("asset-1"));
    });
    await waitFor(() => expect(fillsOf(onBatchSuccess.mock.calls)).toContain(RED), {
      timeout: 1000,
    });
    const painted = onBatchSuccess.mock.calls.length;

    await act(async () => {
      await new Promise((r) => setTimeout(r, 10_800));
    });

    const after = publishesForShape(onBatchSuccess.mock.calls.slice(painted));
    expect(after.length).toBeGreaterThan(0);
    for (const outputs of after) expect(outputs.some((o) => o.fill)).toBe(true);
  }, 60_000);

  it("does not seed from a shape whose values miss what the new shape's rules need", async () => {
    // The donor's values were fetched before a group scoped to its asset arrived: they lack the
    // property that group's rule reads. (Two shapes on one asset share their groups, so a donor can
    // only lack a property when its values predate the group.)
    const { onBatchSuccess, rerender } = await mountThenHangFetches();
    const bp = evalBlueprint(true);
    bp.ruleGroups = [
      ...(bp.ruleGroups ?? []),
      makeRuleGroup({
        id: "rg-age",
        name: "Age",
        enabled: true,
        tags: ["asset-1"],
        rules: [
          makeRule({
            id: "r2",
            expression: "age > 1",
            output: { fill: RED },
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "age",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      }),
    ];
    rerender({ bp });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 200));
    });
    const from = onBatchSuccess.mock.calls.length;

    act(() => {
      document.dispatchEvent(
        new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, {
          detail: {
            shapeKeys: ["drawn-1"],
            linkChanges: {
              "drawn-1": { resourceType: "asset", externalId: "asset-1", space: "cdf_cdm" },
            },
            ruleGroupsByShape: { "drawn-1": ["rg-asset", "rg-age"] },
          },
        })
      );
    });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 900));
    });
    expect(publishesForShape(onBatchSuccess.mock.calls.slice(from))).toEqual([]);
  }, 60_000);
});
