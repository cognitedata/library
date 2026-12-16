/**
 * REGRESSION: after toggling a rule group, a shape linked to a time series later never got its rule
 * evaluated (Inspector stuck on "Awaiting evaluation...", no applied rules) until a page reload.
 *
 * Root cause: the pending toggle snapshot (pendingStructuralBlueprintRef) was only released once
 * Recoil matched it on shapeRuleGroups too. Any later shapeRuleGroups change made that impossible,
 * so every later pass evaluated the stale toggle-time snapshot without the new assignment.
 * LOCK: the snapshot only bridges the rule graph; shape assignments come from the live blueprint.
 */
import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { createMockCogniteClient, renderHookWithProviders } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import * as appSdk from "@cognite/app-sdk/react";
import { act, waitFor } from "@testing-library/react";
import { useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  computeRuleEnabledSig,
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

const TS = "SITE_A.L4.CO.CDS7L840";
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
const tsDrawn = (linked: boolean) => ({
  className: "Rect",
  attrs: {
    id: "drawn-1",
    type: "RECT",
    name: "drawing",
    userGenerated: true,
    ...(linked
      ? { coreTimeseriesExternalId: TS, coreTimeseriesSpace: "cdf_cdm", manualLink: "timeseries" }
      : {}),
  },
  children: [],
});
const tsBlueprint = (linked: boolean) =>
  evalBlueprint({
    ornateShapes: [...(evalBlueprint().ornateShapes ?? []), tsDrawn(linked)] as never,
    ruleGroups: [...(evalBlueprint().ruleGroups ?? []), tsGroup],
    shapeRuleGroups: {
      "shape-asset": ["rg-asset"],
      ...(linked ? { "drawn-1": ["rg-ts"] } : {}),
    },
  });

describe("a shape linked after a rule toggle still gets its rules evaluated", () => {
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
  });

  it("publishes the fired rule for a new time series shape after toggle and Recoil catch-up", async () => {
    const client = createMockCogniteClient();
    mockInstancesRetrieve(client);
    // Latest values at the SDK boundary (read by node through the shared cache): the series reads 90.
    client.datapoints.retrieveLatest = vi.fn(
      async (items: { instanceId?: { space: string; externalId: string } }[]) =>
        items.flatMap((item) =>
          item.instanceId?.externalId === TS
            ? [
                {
                  instanceId: item.instanceId,
                  isString: false,
                  datapoints: [{ timestamp: new Date(), value: 90 }],
                },
              ]
            : []
        )
    ) as never;
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);
    const onBatchSuccess = vi.fn(
      (_outputs: Record<string, RuleOutput[]>, scheduleSidebarPublish?: () => void) => {
        if (scheduleSidebarPublish) setTimeout(scheduleSidebarPublish, 0);
      }
    );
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
      { mockClient: client, initialProps: { bp: tsBlueprint(false) } }
    );
    await waitFor(() => expect(hook.result.current.query.isSuccess).toBe(true), {
      timeout: 20_000,
    });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 300));
    });

    // Toggle the asset group off: the persist path hands the hook a snapshot, then Recoil catches up.
    const before = tsBlueprint(false);
    const toggled: BlueprintDefinition = {
      ...before,
      ruleGroups: (before.ruleGroups ?? []).map((g) =>
        g.id === "rg-asset" ? { ...g, enabled: false } : g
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
    // Recoil catches up on the rule graph, but its shapeRuleGroups never equals the snapshot's
    // (another assignment landed meanwhile), so the old exact-match release never fired.
    hook.rerender({
      bp: {
        ...toggled,
        shapeRuleGroups: { ...toggled.shapeRuleGroups, "other-shape": ["rg-asset"] },
      },
    });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 500));
    });

    // Draw a rectangle and link it to a time series: new shapeRuleGroups key, link event.
    const linked = tsBlueprint(true);
    const withLink: BlueprintDefinition = {
      ...linked,
      ruleGroups: toggled.ruleGroups,
      shapeRuleGroups: { ...linked.shapeRuleGroups, "other-shape": ["rg-asset"] },
    };
    act(() => {
      document.dispatchEvent(
        new CustomEvent(RULE_EVAL_STAGE_HYDRATED_EVENT, {
          detail: {
            shapeKeys: ["drawn-1"],
            linkChanges: {
              "drawn-1": { resourceType: "timeseries", externalId: TS, space: "cdf_cdm" },
            },
          },
        })
      );
    });
    hook.rerender({ bp: withLink });

    await waitFor(
      () => {
        const row = hook.result.current.rows?.find((r) => r.shapeKey === "drawn-1");
        expect(row?.output.find((o) => o.fill)?.fill).toBe("#22c55e");
      },
      { timeout: 8000 }
    );
    const seenFill = onBatchSuccess.mock.calls
      .map((c) => (c[0] as Record<string, RuleOutput[]>)["drawn-1"]?.find((o) => o.fill)?.fill)
      .filter(Boolean);
    expect(seenFill).toContain("#22c55e");
  }, 60_000);
});
