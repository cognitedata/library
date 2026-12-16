import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { RuleGroup } from "@/Blueprint/typings";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  makeBlueprintComment,
  makeBlueprintDefinition,
  makeRule,
  makeRuleGroup,
} from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  dispatchBlueprintClientTool,
  handleEvaluateRelationRuleGroup,
  handleEvaluateRuleGroup,
  handleGetBlueprintReportData,
  handleGetBlueprintTimeseriesValues,
  handleGetViewProperties,
  handleQueryRuleGroupIntersection,
  prefetchReportDisplayNames,
} from "./blueprintToolHandlers";

const evaluateOneRuleGroup = vi.hoisted(() => vi.fn());
const evaluateOneRelationRuleGroup = vi.hoisted(() => vi.fn());
const retrieveAssets = vi.hoisted(() => vi.fn());
const retrieveTimeSeries = vi.hoisted(() => vi.fn());

// Collaborator module is a static import; stubbed to control rule group evaluation outcomes.
vi.mock("./ruleGroupEvaluation", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./ruleGroupEvaluation")>();
  return {
    ...actual,
    evaluateOneRuleGroup,
    evaluateOneRelationRuleGroup,
  };
});

// Data access helper is a static import; stubbed to return mock CDM resources without CDF queries.
vi.mock("@/utils/cdf/cdm-helpers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/cdm-helpers")>();
  return {
    ...actual,
    retrieveAssets,
    retrieveTimeSeries,
  };
});

function blueprintWithResources(): BlueprintDefinition {
  return makeBlueprintDefinition({
    ornateShapes: [
      {
        className: "Rect",
        attrs: { id: "s1", coreAssetExternalId: "asset-1", coreAssetName: "Pump" },
        children: [],
      },
      {
        className: "Rect",
        attrs: { id: "s2", coreTimeseriesExternalId: "ts-1", coreTimeseriesName: "TI-1" },
        children: [],
      },
    ],
    ruleGroups: [
      makeRuleGroup({
        id: "g1",
        name: "Asset Risk",
        rules: [
          makeRule({
            expression: "criticalRisk > 5",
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

describe("handleGetViewProperties", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("returns selectable view properties from SDK", async () => {
    const sdk = createMockCogniteClient();
    sdk.views.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          properties: {
            criticalRisk: { type: { type: "float64" } },
            name: { type: { type: "text" } },
            metadata: { type: { type: "json" } },
          },
        },
      ],
    });

    const result = await handleGetViewProperties(
      { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
      sdk
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("criticalRisk");
    expect(result.text).toContain("name");
  });

  it("requires space, externalId, and version", async () => {
    const result = await handleGetViewProperties({}, createMockCogniteClient());
    expect(result.ok).toBe(false);
  });

  it("surfaces SDK errors", async () => {
    const sdk = createMockCogniteClient();
    sdk.views.retrieve = vi.fn().mockRejectedValue(new Error("not found"));
    const result = await handleGetViewProperties(
      { space: "cdf_cdm", externalId: "Missing", version: "v1" },
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("views.retrieve failed");
  });
});

describe("prefetchReportDisplayNames", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", name: "Pump A" }]);
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "TI-1" }]);
  });

  it("fetches display names for linked assets and timeseries", async () => {
    const result = await prefetchReportDisplayNames(
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.assets.get("asset-1")).toBe("Pump A");
    expect(result.ts.get("ts-1")).toBe("TI-1");
  });

  it("returns empty maps when blueprint has no shapes", async () => {
    const result = await prefetchReportDisplayNames(undefined, createMockCogniteClient());
    expect(result.assets.size).toBe(0);
    expect(result.ts.size).toBe(0);
  });
});

describe("handleEvaluateRuleGroup", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump",
            matchedRule: "High risk",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High risk"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
  });

  it("delegates to scalar evaluator and applies list caps", async () => {
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Asset Risk", topN: 5 },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matches: unknown[]; groupName: string };
    expect(payload.groupName).toBe("Asset Risk");
    expect(payload.matches).toHaveLength(1);
  });

  it("returns error when evaluator fails", async () => {
    evaluateOneRuleGroup.mockResolvedValue({ ok: false, text: "Group not found" });
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Missing" },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toBe("Group not found");
  });
});

describe("handleQueryRuleGroupIntersection", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [{ externalId: "asset-1", shapeKey: "s1", matchedRule: "High risk" }],
        ruleNames: ["High risk", "Low risk"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
  });

  it("returns intersection when all conditions match", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Asset Risk" }] },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBeGreaterThanOrEqual(0);
  });

  it("evaluates multiple conditions and applies optional filters", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Asset Risk",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "s1",
              matchedRule: "High risk",
              resolvedValues: { criticalRisk: 9 },
            },
          ],
          ruleNames: ["High risk"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Other Group",
          matches: [{ externalId: "asset-1", shapeKey: "s1", matchedRule: "Also high" }],
          ruleNames: ["Also high"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      });
    const bp = makeBlueprintDefinition({
      ornateShapes: blueprintWithResources().ornateShapes,
      ruleGroups: [
        makeRuleGroup({ id: "g1", name: "Asset Risk" }),
        makeRuleGroup({ id: "g2", name: "Other Group" }),
      ],
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Asset Risk",
            resolvedValueFilter: { criticalRisk: { gte: 5 } },
          },
          { ruleGroupName: "Other Group", ruleNameFilter: "Also" },
        ],
      },
      bp,
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groupsEvaluated?: string[];
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupsEvaluated).toEqual(["Asset Risk", "Other Group"]);
    expect(payload.groupBreakdown?.length).toBe(2);
  });

  it("rejects when blueprint is missing", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Asset Risk" }] },
      undefined,
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
  });

  it("rejects empty conditions array", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [] },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
  });

  it("rejects condition without ruleGroupName", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{}] },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
  });
});

describe("handleGetBlueprintTimeseriesValues", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", space: "cdf_cdm", name: "TI-1" }]);
  });

  it("returns empty payload when no timeseries shapes match", async () => {
    const bp = makeBlueprintDefinition({ ornateShapes: [] });
    const result = await handleGetBlueprintTimeseriesValues(
      {},
      bp,
      createMockCogniteClient(),
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { items: unknown[] };
    expect(payload.items).toEqual([]);
  });

  it("fails when canvas shapes exist but none are stamped with timeseries ids", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [{ className: "Rect", attrs: { id: "plain" }, children: [] }],
    });
    const result = await handleGetBlueprintTimeseriesValues(
      {},
      bp,
      createMockCogniteClient(),
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("initializing");
  });

  it("fetches values for stamped timeseries shapes", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieveLatest).mockResolvedValue([
      {
        id: 0,
        externalId: "ts-1",
        instanceId: { space: "cdf_cdm", externalId: "ts-1" },
        isString: false,
        datapoints: [{ timestamp: new Date(1), value: 42 }],
      },
    ] as never);
    const result = await handleGetBlueprintTimeseriesValues(
      { nameFilter: "ti" },
      blueprintWithResources(),
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items: Array<{ externalId: string; current: { value: unknown; timestamp: unknown } }>;
    };
    expect(payload.items).toEqual([
      expect.objectContaining({
        externalId: "ts-1",
        current: { value: 42, timestamp: new Date(1).toISOString() },
      }),
    ]);
  });
});

describe("dispatchBlueprintClientTool", () => {
  const sdk = createMockCogniteClient();
  const blueprint = blueprintWithResources();

  beforeEach(() => {
    vi.clearAllMocks();
    sdk.views.retrieve = vi.fn().mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: { type: "float64" } } } }],
    });
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: { groupName: "Asset Risk", matches: [], ruleNames: [] },
    });
  });

  it("routes known tool names to handlers", async () => {
    const ctx = {
      blueprint,
      evaluation: undefined,
      appDmConfig: getAppSettingsFromNode(),
      sdk,
    };

    expect((await dispatchBlueprintClientTool("get_blueprint_context", {}, ctx))?.ok).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "toggle_rule_group",
          { ruleGroupName: "Asset Risk", enabled: false },
          ctx
        )
      )?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "get_view_properties",
          {
            space: "cdf_cdm",
            externalId: "CogniteAsset",
            version: "v1",
          },
          ctx
        )
      )?.ok
    ).toBe(true);
  });

  it("returns null for unknown tools", async () => {
    const result = await dispatchBlueprintClientTool(
      "unknown_tool",
      {},
      {
        blueprint,
        evaluation: undefined,
        appDmConfig: getAppSettingsFromNode(),
        sdk,
      }
    );
    expect(result).toBeNull();
  });

  it("passes live ornate export to assign handler", async () => {
    const liveOrnate = [
      {
        className: "Rect",
        attrs: { id: "live-1", coreAssetExternalId: "asset-live" },
        children: [],
      },
    ];
    const result = await dispatchBlueprintClientTool(
      "assign_rule_group_to_shapes",
      { ruleGroupName: "Asset Risk", target: "all_asset_shapes" },
      {
        blueprint,
        evaluation: undefined,
        appDmConfig: getAppSettingsFromNode(),
        sdk,
        getLiveOrnateExport: () => liveOrnate,
      }
    );
    expect(result?.ok).toBe(true);
    const spec = result?.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(1);
  });

  it("routes report and comment tools when context callbacks are provided", async () => {
    const comments = new Map<string, never[]>();
    const result = await dispatchBlueprintClientTool(
      "get_comment_threads",
      {},
      {
        blueprint,
        evaluation: undefined,
        appDmConfig: getAppSettingsFromNode(),
        sdk,
        getOpenCommentRootsByShapeId: () => comments,
        getCommentResourceLabel: () => "Pump",
      }
    );
    expect(result?.ok).toBe(true);
  });
});

describe("handleEvaluateRelationRuleGroup", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    evaluateOneRelationRuleGroup.mockResolvedValue({
      ok: true,
      data: { groupName: "Rel Group", matches: [] },
    });
  });

  it("rejects when blueprint is missing", async () => {
    const result = await handleEvaluateRelationRuleGroup({}, undefined, createMockCogniteClient());
    expect(result.ok).toBe(false);
  });

  it("delegates to relation evaluator and returns JSON payload", async () => {
    const result = await handleEvaluateRelationRuleGroup(
      { ruleGroupName: "Rel Group" },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    expect(JSON.parse(result.text ?? "{}")).toMatchObject({ groupName: "Rel Group" });
  });

  it("surfaces evaluator errors", async () => {
    evaluateOneRelationRuleGroup.mockResolvedValue({ ok: false, text: "Relation group missing" });
    const result = await handleEvaluateRelationRuleGroup(
      { ruleGroupName: "Missing" },
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toBe("Relation group missing");
  });
});

describe("handleEvaluateRuleGroup optional args", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-2",
            name: "Other",
            matchedRule: "Low",
            resolvedValues: { criticalRisk: 1 },
          },
        ],
        ruleNames: ["High risk"],
      },
    });
  });

  it("applies asset scope, sort field, and topN caps when provided", async () => {
    const bp = blueprintWithResources();
    const liveOrnate = bp.ornateShapes;
    const result = await handleEvaluateRuleGroup(
      {
        ruleGroupName: "Asset Risk",
        assetExternalIds: ["asset-1"],
        assetNames: ["Pump"],
        sortByResolvedValueField: "criticalRisk",
        topN: 1,
      },
      bp,
      createMockCogniteClient(),
      liveOrnate
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      matches: unknown[];
      scopedMatchCount?: number;
      sortedByResolvedValueField?: string;
      topNApplied?: number;
    };
    expect(payload.matches).toHaveLength(1);
    expect(payload.scopedMatchCount).toBe(1);
    expect(payload.sortedByResolvedValueField).toBe("criticalRisk");
    expect(payload.topNApplied).toBe(1);
  });

  it("rejects when blueprint is missing", async () => {
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Asset Risk" },
      undefined,
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
  });
});

describe("handleGetBlueprintTimeseriesValues exceedance mode", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", space: "cdf_cdm", name: "TI-1" }]);
  });

  it("rejects when blueprint is missing", async () => {
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      undefined,
      createMockCogniteClient(),
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
  });

  it("returns success without optional nameFilter or includePrevious", async () => {
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, limit: 50 },
      blueprintWithResources(),
      createMockCogniteClient(),
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { type?: string; items?: unknown[] };
    expect(payload.type).toBe("timeseries_values");
    expect(Array.isArray(payload.items)).toBe(true);
  });
});

describe("handleGetBlueprintReportData (smoke)", () => {
  afterEach(() => {
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("rejects when blueprint is missing", async () => {
    const result = await handleGetBlueprintReportData(
      undefined,
      undefined,
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
  });

  it("returns alerting rules for enabled evaluation with display name cache", async () => {
    const enabled: RuleGroup = {
      id: "g-on",
      name: "Risk On",
      enabled: true,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s1", coreAssetExternalId: "asset-1", coreAssetName: "Pump" },
          children: [],
        },
      ],
      ruleGroups: [enabled],
      shapeRuleGroups: { s1: ["g-on"] },
    });
    const result = await handleGetBlueprintReportData(
      blueprint,
      [
        {
          shapeKey: "s1",
          output: [{ id: "g-on", fill: "#ff0000", expression: "true" }],
          errors: [],
        },
      ],
      createMockCogniteClient(),
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      alertingRules?: Array<{ assets?: string[] }>;
    };
    expect(payload.alertingRules?.length).toBeGreaterThan(0);
  });

  it("includes relation group metadata in alerting rules", async () => {
    const enabled: RuleGroup = {
      id: "g-rel",
      name: "Work Orders",
      enabled: true,
      rules: [
        {
          id: "r1",
          name: "Overdue",
          expression: "workOrders_count > 0",
          output: { fill: "#f00" },
          propertyBinding: [
            {
              space: "cdf_cdm",
              view: "RELATION",
              version: "v1",
              property: "workOrders",
              relationType: "reverse_direct",
              relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
              relationLinkProperty: "asset",
            },
          ],
        },
      ],
    } as unknown as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s1", coreAssetExternalId: "asset-1", coreAssetName: "Pump" },
          children: [],
        },
      ],
      ruleGroups: [enabled],
      shapeRuleGroups: { s1: ["g-rel"] },
    });
    const result = await handleGetBlueprintReportData(
      blueprint,
      [
        {
          shapeKey: "s1",
          output: [
            {
              id: "g-rel",
              fill: "#ff0000",
              expression: "workOrders_count > 0",
              relationCount: 2,
            },
          ],
          errors: [],
        },
      ],
      createMockCogniteClient(),
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump"]]) }
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      alertingRules?: Array<{ isRelationGroup?: boolean; relationCount?: number }>;
    };
    expect(payload.alertingRules?.[0]).toMatchObject({
      isRelationGroup: true,
      relationCount: 2,
    });
  });

  it("builds comment threads when report comment callbacks are provided", async () => {
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s1", coreAssetExternalId: "asset-1", coreAssetName: "Pump" },
          children: [],
        },
      ],
    });
    const comments = new Map([
      [
        "s1",
        [
          makeBlueprintComment({
            externalId: "c-root",
            shapeId: "s1",
            text: "Check valve",
            authorEmail: "a@example.com",
            mentionedEmails: [],
          }),
        ],
      ],
    ]);
    const result = await handleGetBlueprintReportData(
      blueprint,
      [],
      createMockCogniteClient(),
      {
        getOpenCommentRootsByShapeId: () => comments,
        getCommentResourceLabel: () => "Pump",
      },
      { ts: new Map(), assets: new Map([["asset-1", "Pump"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      commentThreads?: Array<{ resource?: string }>;
    };
    expect(payload.commentThreads?.[0]?.resource).toBe("Pump");
  });

  it("on-demand evaluates disabled scalar groups for report alertingRules", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Disabled Risk",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
    const disabled: RuleGroup = {
      id: "g-off",
      name: "Disabled Risk",
      enabled: false,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s1", coreAssetExternalId: "asset-1", coreAssetName: "Pump" },
          children: [],
        },
      ],
      ruleGroups: [disabled],
      shapeRuleGroups: { s1: ["g-off"] },
    });
    const result = await handleGetBlueprintReportData(
      blueprint,
      [],
      createMockCogniteClient(),
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = (result.data?.[0] ?? {}) as {
      alertingRules?: Array<{ ruleGroupName?: string }>;
      _reportEvalDiagnostics?: { disabledGroupCount?: number };
    };
    expect(payload._reportEvalDiagnostics?.disabledGroupCount).toBe(1);
    expect(payload.alertingRules?.some((r) => r.ruleGroupName === "Disabled Risk")).toBe(true);
  });
});

describe("prefetchReportDisplayNames error resilience", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("returns partial maps when asset retrieval fails", async () => {
    retrieveAssets.mockRejectedValue(new Error("assets down"));
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "TI-1" }]);
    const result = await prefetchReportDisplayNames(
      blueprintWithResources(),
      createMockCogniteClient()
    );
    expect(result.ts.get("ts-1")).toBe("TI-1");
    expect(result.assets.size).toBe(0);
  });
});

describe("handleQueryRuleGroupIntersection branch coverage", () => {
  const sdk = createMockCogniteClient();
  const bp = blueprintWithResources();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("rejects missing blueprint and empty conditions", async () => {
    expect((await handleQueryRuleGroupIntersection({ conditions: [] }, undefined, sdk)).ok).toBe(
      false
    );
    expect((await handleQueryRuleGroupIntersection({ conditions: "bad" }, bp, sdk)).ok).toBe(false);
  });

  it("rejects invalid condition objects and empty rule group names", async () => {
    expect((await handleQueryRuleGroupIntersection({ conditions: [null] }, bp, sdk)).ok).toBe(
      false
    );
    expect(
      (await handleQueryRuleGroupIntersection({ conditions: [{ ruleGroupName: "" }] }, bp, sdk)).ok
    ).toBe(false);
  });

  it("surfaces evaluator failures from evaluateOneRuleGroup", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({ ok: false, text: "eval failed" });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Asset Risk" }] },
      bp,
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("eval failed");
  });

  it("emits ruleNameFilter warning when filter excludes all fired matches", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump",
            matchedRule: "High Risk",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High Risk", "Low Risk"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [{ ruleGroupName: "Asset Risk", ruleNameFilter: "Nonexistent" }],
      },
      bp,
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("ruleNameFilter");
  });

  it("emits shapes-with-data warning when rules fire for zero tags", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [],
        ruleNames: ["High Risk"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Asset Risk" }] },
      bp,
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("no shape met the threshold");
  });

  it("emits binding warning when no shapes have data", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [],
        ruleNames: ["High Risk"],
        shapesAssigned: 1,
        shapesWithData: 0,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Asset Risk" }] },
      bp,
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("Property bindings");
  });

  it("intersects multiple groups and applies gt/gte/lt/lte filters on intersection", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Group A",
          matches: [
            {
              externalId: "asset-1",
              name: "Pump",
              matchedRule: "A",
              resolvedValues: { score: 8 },
            },
            {
              externalId: "asset-2",
              name: "Comp",
              matchedRule: "A",
              resolvedValues: { score: 3 },
            },
          ],
          ruleNames: ["A"],
          shapesAssigned: 2,
          shapesWithData: 2,
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Group B",
          matches: [
            {
              externalId: "asset-1",
              name: "Pump",
              matchedRule: "B",
              resolvedValues: { pressure: 12 },
            },
          ],
          ruleNames: ["B"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Group A",
            resolvedValueFilter: { propertyKey: "score", gte: 5 },
          },
          { ruleGroupName: "Group B" },
        ],
      },
      bp,
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      matchCount: number;
      matchedShapes: unknown[];
    };
    expect(payload.matchCount).toBe(1);
    expect(payload.matchedShapes).toHaveLength(1);
  });

  it("removes intersection rows when resolved filter property is missing", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({
      ok: true,
      data: {
        groupName: "Asset Risk",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Asset Risk",
            resolvedValueFilter: { propertyKey: "missingField", gt: 1 },
          },
        ],
      },
      bp,
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(0);
  });
});
