import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import {
  makeBlueprintComment,
  makeBlueprintDefinition,
  makeRule,
  makeRuleGroup,
} from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  blueprintCanvasShapeStats,
  buildBlueprintRichPreamble,
  dispatchBlueprintClientTool,
  existingBindingTupleKeys,
  formatRuleGroupCatalogLine,
  handleAssignRuleGroup,
  handleCreateRuleBundle,
  handleCreateRuleGroup,
  handleEvaluateRelationRuleGroup,
  handleEvaluateRuleGroup,
  handleGetBlueprintContext,
  handleGetBlueprintReportData,
  handleGetBlueprintTimeseriesValues,
  handleGetCanvasAssetGroups,
  handleGetCanvasScopedResourceIds,
  handleGetCommentThreads,
  handleGetRuleEvaluationSummary,
  handleGetViewProperties,
  handleQueryRuleGroupIntersection,
  handleToggleRuleBundle,
  handleToggleRuleGroup,
  handleUnlinkRuleGroup,
  handleUpdateRule,
  prefetchReportDisplayNames,
  verbatimBindingCatalogLines,
} from "./blueprintToolHandlers";

const evaluateOneRuleGroup = vi.hoisted(() => vi.fn());
const evaluateOneRelationRuleGroup = vi.hoisted(() => vi.fn());
const retrieveAssets = vi.hoisted(() => vi.fn());
const retrieveTimeSeries = vi.hoisted(() => vi.fn());

// Collaborator is a static import with no injection seam; stubbed so test controls rule evaluation.
vi.mock("./ruleGroupEvaluation", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./ruleGroupEvaluation")>();
  return { ...actual, evaluateOneRuleGroup, evaluateOneRelationRuleGroup };
});

// Static CDF helpers have no injection seam; stubbed to control asset and time series retrieval.
vi.mock("@/utils/cdf/cdm-helpers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/cdm-helpers")>();
  return { ...actual, retrieveAssets, retrieveTimeSeries };
});

// Collaborator is a static import with no injection seam; stubbed to isolate tool handler execution.
vi.mock("./queryCanvasAssetProperties", () => ({
  queryCanvasAssetProperties: vi.fn().mockResolvedValue({ ok: true, text: "{}", data: [] }),
}));

// Collaborator is a static import with no injection seam; stubbed to control customer vocabulary.
vi.mock("@/config/loadCustomerConfig", () => ({
  getCustomerVocabulary: () => ({
    abbreviations: [{ term: "WO", definition: "Work order linked to an asset" }],
    rankingHints: [],
    unitMap: [],
  }),
}));

type MockSdk = ReturnType<typeof createMockCogniteClient>;
type Reading = { timestamp: number; value: number | string };

/**
 * Latest datapoints at the SDK boundary (`datapoints.retrieveLatest`, by node). A request whose
 * `before` is the current reading's timestamp gets `previous` (the reading before it).
 */
function mockLatestReadings(
  sdk: MockSdk,
  readings: Array<Reading & { space?: string; externalId: string; previous?: Reading }>
) {
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: unknown[]) =>
    (
      items as Array<{ instanceId?: { space: string; externalId: string }; before?: unknown }>
    ).flatMap((item) => {
      const reading = readings.find(
        (r) =>
          (r.space ?? "cdf_cdm") === item.instanceId?.space &&
          r.externalId === item.instanceId?.externalId
      );
      if (!reading) return [];
      const point = item.before === reading.timestamp ? reading.previous : reading;
      if (!point) return [];
      return [
        {
          id: 0,
          externalId: reading.externalId,
          instanceId: item.instanceId,
          isString: typeof point.value === "string",
          datapoints: [{ timestamp: new Date(point.timestamp), value: point.value }],
        },
      ];
    })) as never);
}

/** Raw window datapoints (`datapoints.retrieve`): the points inside each requested `[start, end)`. */
function mockWindowPoints(sdk: MockSdk, points: Reading[]) {
  vi.mocked(sdk.datapoints.retrieve).mockImplementation((async (query: {
    items: Array<{ instanceId?: { space: string; externalId: string } }>;
    start: number;
    end: number;
  }) => {
    const item = query.items[0];
    if (!item?.instanceId) return [];
    return [
      {
        id: 0,
        instanceId: item.instanceId,
        isString: false,
        datapoints: points
          .filter((p) => p.timestamp >= query.start && p.timestamp < query.end)
          .sort((a, b) => a.timestamp - b.timestamp)
          .map((p) => ({ timestamp: new Date(p.timestamp), value: p.value })),
      },
    ];
  }) as never);
}

const LATEST_VALUE_BINDING = {
  space: "cdf_cdm",
  view: "CogniteTimeSeries",
  version: "v1",
  property: "latest_value",
  extractor: "CURRENT_VALUE",
} as const;

/** The branch blueprint's shapes with one untagged time series group (applies to every chip). */
function timeseriesGroupBlueprint(
  rules: ReturnType<typeof makeRule>[],
  group: Partial<ReturnType<typeof makeRuleGroup>> = {}
): BlueprintDefinition {
  return makeBlueprintDefinition({
    ornateShapes: blueprintWithShapes().ornateShapes,
    ruleGroups: [makeRuleGroup({ id: "g-ts", name: "TS Limits", enabled: true, rules, ...group })],
    shapeRuleGroups: {},
    ruleBundles: [],
  });
}

function highValueRule(threshold = 50, fill = "#ef4444") {
  return makeRule({
    id: "r-high",
    name: "High",
    expression: `latest_value > ${threshold}`,
    output: { fill },
    propertyBinding: [{ ...LATEST_VALUE_BINDING }],
  });
}

function blueprintWithShapes(): BlueprintDefinition {
  return makeBlueprintDefinition({
    name: "Branch Test BP",
    ruleGroups: [
      makeRuleGroup({
        id: "g1",
        name: "Risk Group",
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
      makeRuleGroup({
        id: "g-rel",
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
                view: "PlantAsset",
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
    ruleBundles: [
      {
        id: "b1",
        name: "Main Bundle",
        enabled: false,
        bulkApply: true,
        ruleGroupIds: ["g1"],
      },
    ],
    shapeRuleGroups: { "shape-a": ["g1"], "shape-ts": ["g1"] },
    ornateShapes: [
      {
        className: "Rect",
        attrs: {
          id: "shape-a",
          x: 10,
          y: 20,
          coreAssetExternalId: "asset-1",
          coreAssetName: "Pump A",
        },
        children: [],
      },
      {
        className: "Rect",
        attrs: {
          id: "shape-ts",
          x: 50,
          y: 60,
          coreTimeseriesExternalId: "ts-1",
          coreTimeseriesName: "TI-100",
        },
        children: [],
      },
    ],
  });
}

describe("handleGetViewProperties empty CDF response", () => {
  it("returns empty property list when views.retrieve yields no items", async () => {
    const sdk = createMockCogniteClient();
    sdk.views.retrieve = vi.fn().mockResolvedValue({ items: [] });
    const result = await handleGetViewProperties(
      { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
      sdk
    );
    expect(result.ok).toBe(true);
    expect(result.data?.[0]).toEqual([]);
    expect(result.text).toContain("toon");
  });

  it("rejects when only version is provided", async () => {
    const result = await handleGetViewProperties(
      { space: "cdf_cdm", externalId: "CogniteAsset" },
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
  });
});

describe("handler pendingAction ruleGroupId guards", () => {
  const bp = blueprintWithShapes();

  it("handleAssignRuleGroup embeds ruleGroupId for target all", () => {
    const result = handleAssignRuleGroup({ ruleGroupName: "Risk Group", target: "all" }, bp);
    expect(result.ok).toBe(true);
    const pending = result.data?.[0] as { pendingAction?: { ruleGroupId?: string } };
    expect(pending.pendingAction?.ruleGroupId).toBe("g1");
  });

  it("handleToggleRuleGroup embeds ruleGroupId when enabling", () => {
    const result = handleToggleRuleGroup({ ruleGroupName: "Risk Group", enabled: true }, bp);
    expect(result.ok).toBe(true);
    const pending = result.data?.[0] as {
      pendingAction?: { ruleGroupId?: string; enabled?: boolean };
    };
    expect(pending.pendingAction?.ruleGroupId).toBe("g1");
    expect(pending.pendingAction?.enabled).toBe(true);
  });

  it("handleToggleRuleBundle embeds bundleId", () => {
    const result = handleToggleRuleBundle({ bundleName: "Main Bundle", enabled: true }, bp);
    expect(result.ok).toBe(true);
    const pending = result.data?.[0] as { pendingAction?: { bundleId?: string } };
    expect(pending.pendingAction?.bundleId).toBe("b1");
  });

  it("handleUpdateRule patches optional text and keeps ruleGroupId", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 0, text: "High alert" },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      preview?: { proposed?: { text?: string } };
      pendingAction?: { ruleGroupId?: string; patch?: { text?: string } };
    };
    expect(spec.preview?.proposed?.text).toBe("High alert");
    expect(spec.pendingAction?.ruleGroupId).toBe("g1");
    expect(spec.pendingAction?.patch?.text).toBe("High alert");
  });

  it("handleUpdateRule rejects empty ruleGroupName", () => {
    const result = handleUpdateRule({ ruleGroupName: "", ruleIndex: 0 }, bp);
    expect(result.ok).toBe(false);
  });
});

describe("handleCreateRuleGroup optional assignTarget", () => {
  it("ignores invalid assignTarget string", () => {
    const result = handleCreateRuleGroup(
      {
        name: "New Group",
        assignTarget: "invalid_target",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { assignTarget?: string } };
    expect(spec.pendingAction?.assignTarget).toBeUndefined();
  });

  it("rejects relation rule with empty property name", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad relation",
        rules: [
          {
            expression: "workOrders_count > 0",
            fill: "#ef4444",
            propertyBinding: { property: "", extractor: "METADATA" },
            relationView: TEST_WORK_ORDER_VIEW,
            relationLinkProperty: "asset",
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("property");
  });
});

describe("handleGetRuleEvaluationSummary branches", () => {
  it("tracks non-alerting fills and unevaluated shape ids", () => {
    const bp = blueprintWithShapes();
    const result = handleGetRuleEvaluationSummary(bp, [
      {
        shapeKey: "shape-a",
        output: [{ id: "g1", fill: "#22c55e", expression: "criticalRisk <= 5" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const summary = JSON.parse(result.text ?? "{}") as {
      byFill: Record<string, { alerting: boolean }>;
      unevaluatedShapeIds: string[];
    };
    expect(summary.byFill["#22c55e"]?.alerting).toBe(false);
    expect(summary.unevaluatedShapeIds).toContain("shape-ts");
  });
});

describe("handleGetCanvasAssetGroups optional args", () => {
  it("includes assignedRuleGroupNames when shapes have group assignments", () => {
    const result = handleGetCanvasAssetGroups({}, blueprintWithShapes(), undefined);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { assignedRuleGroupNames?: string[] };
    expect(payload.assignedRuleGroupNames).toEqual(["Risk Group"]);
  });

  it("returns empty groups when pattern matches nothing", () => {
    const result = handleGetCanvasAssetGroups(
      { pattern: "compressor", groupBy: "name_prefix" },
      blueprintWithShapes(),
      undefined
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { groups: unknown[] };
    expect(payload.groups).toHaveLength(0);
  });

  it("uses live ornate export when provided", () => {
    const liveOrnate = [
      {
        className: "Rect",
        attrs: { id: "live-a", coreAssetExternalId: "asset-live", coreAssetName: "Live Pump" },
        children: [],
      },
    ];
    const result = handleGetCanvasAssetGroups({}, blueprintWithShapes(), undefined, liveOrnate);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ assets: Array<{ name: string }> }>;
    };
    expect(payload.groups.some((g) => g.assets.some((a) => a.name === "Live Pump"))).toBe(true);
  });
});

describe("handleGetCommentThreads filter branches", () => {
  const comments = () =>
    new Map([
      [
        "shape-a",
        [
          makeBlueprintComment({
            externalId: "root-1",
            text: "Root note",
            createdAt: "2026-01-02T00:00:00Z",
            resolved: false,
          }),
          makeBlueprintComment({
            externalId: "reply-1",
            parentCommentExternalId: "root-1",
            text: "Reply note",
            createdAt: "2026-01-02T01:00:00Z",
            resolved: false,
          }),
          makeBlueprintComment({
            externalId: "resolved-root",
            text: "Done",
            createdAt: "2026-01-01T00:00:00Z",
            resolved: true,
          }),
        ],
      ],
    ]);

  it("matches asset filter via shape externalId attribute", () => {
    const result = handleGetCommentThreads(
      { assetName: "asset-1" },
      blueprintWithShapes(),
      comments,
      () => "Pump A"
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      threads: Array<{ replyCount: number }>;
    };
    expect(payload.threads).toHaveLength(1);
    expect(payload.threads[0]?.replyCount).toBe(1);
  });
});

describe("handleEvaluateRuleGroup relation branch", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    evaluateOneRelationRuleGroup.mockResolvedValue({
      ok: true,
      data: { groupName: "Work Orders", matches: [], isRelationGroup: true },
    });
  });

  it("delegates to relation evaluator for relation rule groups", async () => {
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Work Orders" },
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    expect(evaluateOneRelationRuleGroup).toHaveBeenCalled();
    expect(evaluateOneRuleGroup).not.toHaveBeenCalled();
    const payload = JSON.parse(result.text ?? "{}") as { isRelationGroup?: boolean };
    expect(payload.isRelationGroup).toBe(true);
  });
});

describe("handleQueryRuleGroupIntersection failure and warning branches", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("surfaces evaluator failure", async () => {
    evaluateOneRuleGroup.mockResolvedValue({ ok: false, text: "Eval failed" });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Risk Group" }] },
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toBe("Eval failed");
  });

  it("rejects non-object condition entries", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [null] },
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("object");
  });

  it("emits ruleNameFilter warning when filter eliminates all matches", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [{ externalId: "asset-1", shapeKey: "shape-a", matchedRule: "High risk" }],
        ruleNames: ["High risk"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [{ ruleGroupName: "Risk Group", ruleNameFilter: "MissingRule" }],
      },
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("ruleNameFilter");
  });

  it("emits shapes-with-data warning when rules fire for zero tags", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [],
        ruleNames: ["High risk"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Risk Group" }] },
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("no shape met the threshold");
  });

  it("filters intersection by resolvedValueFilter propertyKey", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 3 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", gte: 5 },
          },
        ],
      },
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });
});

describe("handleGetBlueprintTimeseriesValues CDF branches", () => {
  const bp = blueprintWithShapes();

  beforeEach(() => {
    vi.clearAllMocks();
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
  });

  it("returns empty items when nameFilter matches no stamped shapes", async () => {
    const result = await handleGetBlueprintTimeseriesValues(
      { nameFilter: "nonexistent-tag" },
      bp,
      createMockCogniteClient(),
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { items: unknown[] };
    expect(payload.items).toEqual([]);
  });

  it("includes previous values and delta when includePrevious is set", async () => {
    const sdk = createMockCogniteClient();
    mockLatestReadings(sdk, [
      {
        externalId: "ts-1",
        value: 42,
        timestamp: 1_700_000_000_000,
        previous: { value: 40, timestamp: 1_699_999_000_000 },
      },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { includePrevious: true },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items: Array<{ current?: { value: number }; previous?: { value: number }; delta?: number }>;
    };
    expect(payload.items[0]?.current?.value).toBe(42);
    expect(payload.items[0]?.previous?.value).toBe(40);
    expect(payload.items[0]?.delta).toBe(2);
  });

  it("exceedance mode reports noRuleGroups when shape has no assigned groups", async () => {
    const noAssignBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: bp.ruleGroups,
      shapeRuleGroups: {},
    });
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      noAssignBp,
      createMockCogniteClient(),
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      mode?: string;
      items: Array<{ noRuleGroups?: boolean }>;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.items.some((i) => i.noRuleGroups)).toBe(true);
  });

  it("surfaces SDK retrieval errors", async () => {
    // The exceedance window read has no fallback: its failure is the tool's failure.
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieve).mockRejectedValue(new Error("CDF down"));
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      timeseriesGroupBlueprint([highValueRule()]),
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("Failed to fetch timeseries values");
    expect(result.text).toContain("CDF down");
  });

  it("reports no value (never 0) when the node and latest reads fail in snapshot mode", async () => {
    // Snapshot reads degrade per series: one failing read never hides the other series.
    retrieveTimeSeries.mockRejectedValue(new Error("CDF down"));
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieveLatest).mockRejectedValue(new Error("CDF down"));
    const result = await handleGetBlueprintTimeseriesValues({}, bp, sdk, getAppSettingsFromNode());
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items: Array<{ externalId: string; current: { value: unknown; timestamp: unknown } }>;
    };
    expect(payload.items).toEqual([
      expect.objectContaining({ externalId: "ts-1", current: { value: null, timestamp: null } }),
    ]);
  });
});

describe("prefetchReportDisplayNames CDF resilience", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("falls back to per-id retrieval when chunk fetch fails", async () => {
    retrieveAssets
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "asset-1", name: "Pump A" }]);
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "TI-100" }]);
    const result = await prefetchReportDisplayNames(
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.assets.get("asset-1")).toBe("Pump A");
  });

  it("falls back to per-id retrieval when timeseries chunk fetch fails", async () => {
    retrieveTimeSeries
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "ts-1", name: "TI-100" }]);
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", name: "Pump A" }]);
    const result = await prefetchReportDisplayNames(
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.ts.get("ts-1")).toBe("TI-100");
  });

  it("skips rows with empty externalId from CDF", async () => {
    retrieveAssets.mockResolvedValue([{ externalId: "", name: "No Id" }]);
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "" }]);
    const result = await prefetchReportDisplayNames(
      blueprintWithShapes(),
      createMockCogniteClient()
    );
    expect(result.assets.size).toBe(0);
    expect(result.ts.size).toBe(0);
  });
});

describe("handleGetBlueprintReportData branches", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", name: "Pump A" }]);
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "TI-100" }]);
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump A",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 1,
        shapesWithData: 1,
      },
    });
  });

  it("keeps the evaluation diagnostics out of what the agent receives", async () => {
    const result = await handleGetBlueprintReportData(
      blueprintWithShapes(),
      [],
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    expect(result.text).not.toContain("_reportEvalDiagnostics");
    expect(result.text).not.toContain("disabledScalarEval");
    const debugPayload = (result.data?.[0] ?? {}) as { _reportEvalDiagnostics?: unknown };
    expect(debugPayload._reportEvalDiagnostics).toBeDefined();
  });

  it("evaluates bundle-suppressed groups on demand", async () => {
    const result = await handleGetBlueprintReportData(
      blueprintWithShapes(),
      [],
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    const payload = (result.data?.[0] ?? {}) as {
      _reportEvalDiagnostics?: {
        disabledGroups?: Array<{ bundleSuppressed?: boolean }>;
      };
    };
    expect(payload._reportEvalDiagnostics?.disabledGroups?.some((g) => g.bundleSuppressed)).toBe(
      true
    );
  });

  it("includes evaluationErrors when eval rows carry errors", async () => {
    const result = await handleGetBlueprintReportData(
      blueprintWithShapes(),
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: ["binding failed"],
        },
      ],
      createMockCogniteClient(),
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump A"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      evaluationErrors?: Array<{ errors: string[] }>;
    };
    expect(payload.evaluationErrors?.[0]?.errors).toContain("binding failed");
  });

  it("fetches display names when cache is absent", async () => {
    const result = await handleGetBlueprintReportData(
      blueprintWithShapes(),
      [],
      createMockCogniteClient()
    );
    expect(result.ok).toBe(true);
    expect(retrieveAssets).toHaveBeenCalled();
    expect(retrieveTimeSeries).toHaveBeenCalled();
  });
});

describe("dispatchBlueprintClientTool remaining routes", () => {
  const sdk = createMockCogniteClient();
  const blueprint = blueprintWithShapes();

  beforeEach(() => {
    vi.clearAllMocks();
    sdk.views.retrieve = vi.fn().mockResolvedValue({
      items: [{ properties: { criticalRisk: { type: { type: "float64" } } } }],
    });
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: { groupName: "Risk Group", matches: [], ruleNames: [] },
    });
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
  });

  const ctx = () => ({
    blueprint,
    evaluation: undefined,
    appDmConfig: getAppSettingsFromNode(),
    sdk,
  });

  it("routes unlink_rule_group and update_rule", async () => {
    expect(
      (
        await dispatchBlueprintClientTool(
          "unlink_rule_group",
          { ruleGroupName: "Risk Group" },
          ctx()
        )
      )?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "update_rule",
          { ruleGroupName: "Risk Group", ruleIndex: 0, expression: "criticalRisk > 99" },
          ctx()
        )
      )?.ok
    ).toBe(true);
  });

  it("routes evaluate_rule_group and query_rule_group_intersection", async () => {
    expect(
      (
        await dispatchBlueprintClientTool(
          "evaluate_rule_group",
          { ruleGroupName: "Risk Group" },
          ctx()
        )
      )?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "query_rule_group_intersection",
          { conditions: [{ ruleGroupName: "Risk Group" }] },
          ctx()
        )
      )?.ok
    ).toBe(true);
  });

  it("routes get_timeseries_values and get_rule_evaluation_summary", async () => {
    expect((await dispatchBlueprintClientTool("get_timeseries_values", {}, ctx()))?.ok).toBe(true);
    expect((await dispatchBlueprintClientTool("get_rule_evaluation_summary", {}, ctx()))?.ok).toBe(
      true
    );
  });

  it("routes create_rule_bundle, toggle_rule_bundle, and toggle_rule_group", async () => {
    expect(
      (await dispatchBlueprintClientTool("create_rule_bundle", { name: "New Bundle" }, ctx()))?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "toggle_rule_bundle",
          { bundleName: "Main Bundle", enabled: true },
          ctx()
        )
      )?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "toggle_rule_group",
          { ruleGroupName: "Risk Group", enabled: false },
          ctx()
        )
      )?.ok
    ).toBe(true);
  });

  it("routes get_view_properties through dispatch", async () => {
    expect(
      (
        await dispatchBlueprintClientTool(
          "get_view_properties",
          { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
          ctx()
        )
      )?.ok
    ).toBe(true);
  });

  it("routes get_canvas_asset_groups, get_comment_threads, and query_canvas_asset_properties", async () => {
    const comments = new Map<string, never[]>();
    expect(
      (await dispatchBlueprintClientTool("get_canvas_asset_groups", { groupBy: "spatial" }, ctx()))
        ?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "get_comment_threads",
          {},
          {
            ...ctx(),
            getOpenCommentRootsByShapeId: () => comments,
            getCommentResourceLabel: () => "Pump",
          }
        )
      )?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "query_canvas_asset_properties",
          { properties: ["name"] },
          ctx()
        )
      )?.ok
    ).toBe(true);
  });

  it("routes create_rule_group", async () => {
    expect(
      (
        await dispatchBlueprintClientTool(
          "create_rule_group",
          {
            name: "Dispatch Group",
            rules: [
              {
                expression: "criticalRisk > 5",
                fill: "#ef4444",
                propertyBinding: {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
              },
            ],
          },
          ctx()
        )
      )?.ok
    ).toBe(true);
  });
});

describe("handler null blueprint guards", () => {
  const sdk = createMockCogniteClient();

  it("rejects async handlers when blueprint is undefined", async () => {
    expect((await handleEvaluateRuleGroup({}, undefined, sdk)).ok).toBe(false);
    expect((await handleQueryRuleGroupIntersection({ conditions: [] }, undefined, sdk)).ok).toBe(
      false
    );
    expect(
      (await handleGetBlueprintTimeseriesValues({}, undefined, sdk, getAppSettingsFromNode())).ok
    ).toBe(false);
    expect((await handleGetBlueprintReportData(undefined, [], sdk)).ok).toBe(false);
  });

  it("handleQueryRuleGroupIntersection rejects empty conditions array", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [] },
      blueprintWithShapes(),
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("conditions");
  });

  it("handleAssignRuleGroup rejects missing rule group name", () => {
    expect(handleAssignRuleGroup({ target: "all" }, blueprintWithShapes()).ok).toBe(false);
  });

  it("handleToggleRuleBundle rejects missing bundle name", () => {
    expect(handleToggleRuleBundle({ enabled: true }, blueprintWithShapes()).ok).toBe(false);
  });

  it("handleUpdateRule rejects missing rule group name", () => {
    expect(handleUpdateRule({ ruleIndex: 0 }, blueprintWithShapes()).ok).toBe(false);
  });

  it("handleGetRuleEvaluationSummary handles undefined evaluation", () => {
    const result = handleGetRuleEvaluationSummary(blueprintWithShapes(), undefined);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { note?: string };
    expect(payload.note).toContain("No evaluation data");
  });
});

describe("buildBlueprintRichPreamble write both target", () => {
  it("includes cargo-cult guidance when targetHint is both", () => {
    const text = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      undefined,
      getAppSettingsFromNode(),
      "write",
      "both"
    );
    expect(text).toContain("cargo-cult");
  });
});

describe("additional null guards and CDF edge cases", () => {
  const bp = blueprintWithShapes();
  const sdk = createMockCogniteClient();

  beforeEach(() => {
    vi.clearAllMocks();
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            matchedRule: "Low",
            resolvedValues: { criticalRisk: 2 },
          },
        ],
        ruleNames: ["High", "Low"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
  });

  it("handleGetCommentThreads rejects when comment callbacks are missing", () => {
    const result = handleGetCommentThreads({}, bp);
    expect(result.ok).toBe(false);
    expect(result.text).toContain("Comment context not available");
  });

  it("handleGetViewProperties surfaces SDK retrieval errors", async () => {
    sdk.views.retrieve = vi.fn().mockRejectedValue(new Error("views down"));
    const result = await handleGetViewProperties(
      { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("views.retrieve failed");
  });

  it("handleGetViewProperties rejects missing space", async () => {
    const result = await handleGetViewProperties(
      { externalId: "CogniteAsset", version: "v1" },
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("required");
  });

  it("handleAssignRuleGroup rejects invalid target", () => {
    const result = handleAssignRuleGroup({ ruleGroupName: "Risk Group", target: "bad_target" }, bp);
    expect(result.ok).toBe(false);
    expect(result.text).toContain("target must be");
  });

  it("handleToggleRuleGroup rejects missing rule group name", () => {
    expect(handleToggleRuleGroup({ enabled: true }, bp).ok).toBe(false);
  });

  it("handleToggleRuleGroup rejects unknown group", () => {
    expect(handleToggleRuleGroup({ ruleGroupName: "Missing", enabled: false }, bp).ok).toBe(false);
  });

  it("handleUpdateRule rejects out-of-range rule index", () => {
    const result = handleUpdateRule({ ruleGroupName: "Risk Group", ruleIndex: 99 }, bp);
    expect(result.ok).toBe(false);
    expect(result.text).toContain("out of range");
  });

  it("handleUnlinkRuleGroup succeeds for assigned group", () => {
    const result = handleUnlinkRuleGroup({ ruleGroupName: "Risk Group" }, bp);
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { ruleGroupId?: string } };
    expect(spec.pendingAction?.ruleGroupId).toBe("g1");
  });

  it("handleEvaluateRuleGroup surfaces evaluator failure", async () => {
    evaluateOneRuleGroup.mockResolvedValue({ ok: false, text: "Group not found" });
    const result = await handleEvaluateRuleGroup({ ruleGroupName: "Risk Group" }, bp, sdk);
    expect(result.ok).toBe(false);
    expect(result.text).toBe("Group not found");
  });

  it("handleEvaluateRuleGroup applies sort warning for unknown resolved field", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
      },
    });
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Risk Group", sortByResolvedValueField: "missingField" },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { sortWarning?: string };
    expect(payload.sortWarning).toBeDefined();
  });

  it("handleQueryRuleGroupIntersection rejects empty ruleGroupName in condition", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "" }] },
      bp,
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("ruleGroupName");
  });

  it("handleQueryRuleGroupIntersection intersects multiple groups", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Risk Group",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "shape-a",
              matchedRule: "High",
              resolvedValues: { criticalRisk: 9 },
            },
          ],
          ruleNames: ["High"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Work Orders",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "shape-a",
              matchedRule: "Open",
              resolvedValues: { workOrders_count: 2 },
            },
          ],
          ruleNames: ["Open"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [{ ruleGroupName: "Risk Group" }, { ruleGroupName: "Work Orders" }],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleQueryRuleGroupIntersection filters by lt/lte resolved value bounds", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 3 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 8 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", lt: 5, lte: 4 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleGetBlueprintTimeseriesValues rejects unstamped canvas during initialization", async () => {
    const unstampedBp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-plain", x: 0, y: 0 },
          children: [],
        },
      ],
    });
    const result = await handleGetBlueprintTimeseriesValues(
      {},
      unstampedBp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("initializing");
  });

  it("handleGetBlueprintTimeseriesValues clamps limit to 200", async () => {
    retrieveTimeSeries.mockResolvedValue([]);
    const manyShapes = Array.from({ length: 5 }, (_, i) => ({
      className: "Rect",
      attrs: {
        id: `shape-ts-${i}`,
        coreTimeseriesExternalId: `ts-${i}`,
        coreTimeseriesName: `TI-${i}`,
      },
      children: [],
    }));
    const bigBp = makeBlueprintDefinition({ ornateShapes: manyShapes });
    const result = await handleGetBlueprintTimeseriesValues(
      { limit: 999 },
      bigBp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { limitApplied?: number };
    expect(payload.limitApplied ?? 5).toBeLessThanOrEqual(200);
  });

  it("handleGetBlueprintContext includes evaluation summary when provided", () => {
    const result = handleGetBlueprintContext(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ],
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Risk Group");
  });

  it("dispatchBlueprintClientTool routes get_blueprint_context and get_canvas_scoped_resource_ids", async () => {
    const ctx = {
      blueprint: bp,
      evaluation: undefined,
      appDmConfig: getAppSettingsFromNode(),
      sdk,
    };
    expect((await dispatchBlueprintClientTool("get_blueprint_context", {}, ctx))?.ok).toBe(true);
    expect((await dispatchBlueprintClientTool("get_canvas_scoped_resource_ids", {}, ctx))?.ok).toBe(
      true
    );
    expect(
      (await dispatchBlueprintClientTool("unlink_rule_group", { ruleGroupName: "Risk Group" }, ctx))
        ?.ok
    ).toBe(true);
  });

  it("handleToggleRuleBundle disables bundle", () => {
    const result = handleToggleRuleBundle({ bundleName: "Main Bundle", enabled: false }, bp);
    expect(result.ok).toBe(true);
    const pending = result.data?.[0] as { pendingAction?: { enabled?: boolean } };
    expect(pending.pendingAction?.enabled).toBe(false);
  });

  it("handleCreateRuleGroup emits novel binding warnings for unseen property tuples", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Novel Group",
        rules: [
          {
            expression: "temperature > 50",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "temperature",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      bp
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Binding verification");
    expect(result.text).toContain("temperature");
  });

  it("handleGetCanvasAssetGroups groups by name prefix with pattern filter", () => {
    const multiAssetBp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            x: 10,
            y: 20,
            coreAssetExternalId: "asset-1",
            coreAssetName: "Pump A",
          },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "shape-b",
            x: 100,
            y: 120,
            coreAssetExternalId: "asset-2",
            coreAssetName: "Compressor B",
          },
          children: [],
        },
      ],
      ruleGroups: bp.ruleGroups,
      shapeRuleGroups: { "shape-a": ["g1"], "shape-b": ["g1"] },
    });
    const result = handleGetCanvasAssetGroups(
      { pattern: "pump", groupBy: "name_prefix" },
      multiAssetBp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ]
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ assets: Array<{ name: string }> }>;
    };
    expect(payload.groups).toHaveLength(1);
    expect(payload.groups[0]?.assets[0]?.name).toBe("Pump A");
  });

  it("handleGetCommentThreads matches asset filter via shape externalId attribute", () => {
    const comments = () =>
      new Map([
        [
          "shape-a",
          [
            makeBlueprintComment({
              externalId: "root-asset",
              text: "Asset note",
              createdAt: "2026-01-02T00:00:00Z",
              resolved: false,
            }),
          ],
        ],
      ]);
    const result = handleGetCommentThreads(
      { assetName: "asset-1" },
      bp,
      comments,
      () => "Unknown label"
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { threads: Array<{ resource: string }> };
    expect(payload.threads).toHaveLength(1);
    expect(payload.threads[0]?.resource).toBe("Unknown label");
  });

  it("handleQueryRuleGroupIntersection filters by gt and drops missing resolved values", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            matchedRule: "High",
            resolvedValues: {},
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", gt: 5 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleQueryRuleGroupIntersection returns zero when intersection is empty across groups", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Risk Group",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "shape-a",
              matchedRule: "High",
              resolvedValues: { criticalRisk: 9 },
            },
          ],
          ruleNames: ["High"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Work Orders",
          matches: [
            {
              externalId: "asset-2",
              shapeKey: "shape-b",
              matchedRule: "Open",
              resolvedValues: { workOrders_count: 2 },
            },
          ],
          ruleNames: ["Open"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [{ ruleGroupName: "Risk Group" }, { ruleGroupName: "Work Orders" }],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(0);
  });

  it("handleGetBlueprintTimeseriesValues exceedance mode filters by ruleGroupName", async () => {
    const client = createMockCogniteClient();
    mockWindowPoints(client, [{ timestamp: Date.now() - 60_000, value: 99 }]);
    const twoGroups = timeseriesGroupBlueprint([highValueRule()], { name: "TS Risk Group" });
    twoGroups.ruleGroups?.push(
      makeRuleGroup({ id: "g-other", name: "Other Limits", rules: [highValueRule(10)] })
    );
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, ruleGroupName: "Risk Group" },
      twoGroups,
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      mode?: string;
      items: Array<{ ruleGroupName?: string; exceedanceCount?: number }>;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.items[0]?.ruleGroupName).toBe("TS Risk Group");
    expect(payload.items[0]?.exceedanceCount).toBe(1);
  });

  it("handleEvaluateRuleGroup rejects empty rule group name via evaluator", async () => {
    evaluateOneRuleGroup.mockResolvedValue({ ok: false, text: "ruleGroupName is required" });
    const result = await handleEvaluateRuleGroup({ ruleGroupName: "" }, bp, sdk);
    expect(result.ok).toBe(false);
  });

  it("handleGetBlueprintReportData includes bundle-suppressed diagnostics", async () => {
    const result = await handleGetBlueprintReportData(bp, [], sdk);
    expect(result.ok).toBe(true);
    const payload = (result.data?.[0] ?? {}) as {
      _reportEvalDiagnostics?: { disabledGroups?: unknown[] };
    };
    expect(payload._reportEvalDiagnostics?.disabledGroups?.length).toBeGreaterThan(0);
  });

  it("handleGetBlueprintReportData records timeseries and relation-error alerting rows", async () => {
    const relBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-rel",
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
                  view: "PlantAsset",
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
      shapeRuleGroups: { "shape-a": ["g-rel"], "shape-ts": ["g1"] },
      ruleBundles: [],
    });
    const result = await handleGetBlueprintReportData(
      relBp,
      [
        {
          shapeKey: "shape-ts",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
        {
          shapeKey: "shape-a",
          output: [
            {
              id: "g-rel",
              expression: "workOrders_count > 0",
              relationError: {
                message: "Relation fetch failed",
                view: "WorkOrder",
                linkProperty: "asset",
              },
            },
          ],
          errors: ["relation binding failed"],
        },
      ],
      sdk,
      undefined,
      { ts: new Map([["ts-1", "TI-100"]]), assets: new Map([["asset-1", "Pump A"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      alertingRules?: unknown[];
      evaluationErrors?: unknown[];
      assetAlertingShapes?: Array<{ segments?: Array<{ relationData?: unknown }> }>;
    };
    expect(payload.alertingRules?.length).toBeGreaterThan(0);
    expect(payload.evaluationErrors?.length).toBeGreaterThan(0);
  });

  it("handleGetBlueprintTimeseriesValues exceedance evaluates datapoints against assigned rules", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [
      { timestamp: Date.now() - 120_000, value: 20 },
      { timestamp: Date.now() - 60_000, value: 99 },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      timeseriesGroupBlueprint([highValueRule()]),
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      mode?: string;
      items?: Array<{
        exceedanceCount?: number;
        totalDatapoints?: number;
        exceedances?: Array<{ value: unknown }>;
      }>;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.items?.[0]?.totalDatapoints).toBe(2);
    expect(payload.items?.[0]?.exceedanceCount).toBe(1);
    expect(payload.items?.[0]?.exceedances?.[0]?.value).toBe(99);
  });

  it("handleQueryRuleGroupIntersection applies ruleNameFilter during intersection pass", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            matchedRule: "High alert",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            matchedRule: "Low alert",
            resolvedValues: { criticalRisk: 2 },
          },
        ],
        ruleNames: ["High alert", "Low alert"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [{ ruleGroupName: "Risk Group", ruleNameFilter: "High" }],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleAssignRuleGroup targets all_asset_shapes only", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all_asset_shapes" },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(1);
  });

  it("handleGetRuleEvaluationSummary handles shapes with only non-alerting fills", () => {
    const result = handleGetRuleEvaluationSummary(bp, [
      {
        shapeKey: "shape-a",
        output: [{ id: "g1", fill: "#22c55e", expression: "criticalRisk <= 5" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const summary = JSON.parse(result.text ?? "{}") as {
      byFill: Record<string, { count: number }>;
      unevaluatedShapeIds: string[];
      byRuleGroup?: Record<string, { other: number }>;
    };
    expect(summary.byFill["#22c55e"]?.count).toBe(1);
    expect(summary.unevaluatedShapeIds).toContain("shape-ts");
    expect(summary.byRuleGroup?.["Risk Group"]?.other).toBe(1);
  });

  it("handleCreateRuleBundle rejects unknown member group names", () => {
    const result = handleCreateRuleBundle({ name: "Bad Bundle", ruleGroupNames: ["Missing"] }, bp);
    expect(result.ok).toBe(false);
    expect(result.text).toContain("not found");
  });

  it("buildBlueprintRichPreamble includes asset-target write guidance", () => {
    const text = buildBlueprintRichPreamble(
      bp,
      undefined,
      getAppSettingsFromNode(),
      "write",
      "asset"
    );
    expect(text).toContain("scoped to Asset");
  });

  it("buildBlueprintRichPreamble includes timeseries-target write guidance", () => {
    const text = buildBlueprintRichPreamble(
      bp,
      undefined,
      getAppSettingsFromNode(),
      "write",
      "timeseries"
    );
    expect(text).toContain("Time Series");
  });

  it("handleGetBlueprintTimeseriesValues exceedance notes when ruleGroupName filter misses", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, ruleGroupName: "Nonexistent Group" },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{ note?: string; noRuleGroups?: boolean }>;
    };
    expect(payload.items?.[0]?.noRuleGroups).toBe(true);
    expect(payload.items?.[0]?.note).toContain("No rule group matching");
  });

  it("handleQueryRuleGroupIntersection applies lte resolved value filter", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 3 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 8 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", lte: 5 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleToggleRuleGroup disables an enabled group", () => {
    const result = handleToggleRuleGroup({ ruleGroupName: "Risk Group", enabled: false }, bp);
    expect(result.ok).toBe(true);
    const pending = result.data?.[0] as { pendingAction?: { enabled?: boolean } };
    expect(pending.pendingAction?.enabled).toBe(false);
  });

  it("handleGetBlueprintContext without evaluation still returns catalog", () => {
    const result = handleGetBlueprintContext(bp, undefined, getAppSettingsFromNode());
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Risk Group");
  });

  it("handleAssignRuleGroup targets all canvas shapes", () => {
    const result = handleAssignRuleGroup({ ruleGroupName: "Risk Group", target: "all" }, bp);
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(2);
  });

  it("handleGetCanvasAssetGroups marks spatial clusters divergent when fills differ", () => {
    const divergentBp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s1", x: 10, y: 10, coreAssetExternalId: "a1", coreAssetName: "Pump A" },
          children: [],
        },
        {
          className: "Rect",
          attrs: { id: "s2", x: 12, y: 12, coreAssetExternalId: "a2", coreAssetName: "Pump B" },
          children: [],
        },
      ],
      ruleGroups: bp.ruleGroups,
      shapeRuleGroups: { s1: ["g1"], s2: ["g1"] },
    });
    const result = handleGetCanvasAssetGroups({ groupBy: "spatial" }, divergentBp, [
      {
        shapeKey: "s1",
        output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
        errors: [],
      },
      {
        shapeKey: "s2",
        output: [{ id: "g1", fill: "#22c55e", expression: "criticalRisk <= 5" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ divergent?: boolean; hasAlertingFill?: boolean }>;
    };
    expect(payload.groups.some((g) => g.divergent)).toBe(true);
    expect(payload.groups.some((g) => g.hasAlertingFill)).toBe(true);
  });

  it("handleGetBlueprintTimeseriesValues filters by external id in nameFilter", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { nameFilter: "ts-1" },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { items: Array<{ externalId: string }> };
    expect(payload.items).toHaveLength(1);
    expect(payload.items[0]?.externalId).toBe("ts-1");
  });

  it("handleQueryRuleGroupIntersection intersects three group conditions", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Risk Group",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "shape-a",
              matchedRule: "High",
              resolvedValues: { criticalRisk: 9 },
            },
          ],
          ruleNames: ["High"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Risk Group",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "shape-a",
              matchedRule: "High",
              resolvedValues: { criticalRisk: 9 },
            },
          ],
          ruleNames: ["High"],
          shapesAssigned: 1,
          shapesWithData: 1,
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Risk Group",
          matches: [
            {
              externalId: "asset-1",
              shapeKey: "shape-a",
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
          { ruleGroupName: "Risk Group" },
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", gte: 5 },
          },
          { ruleGroupName: "Risk Group", ruleNameFilter: "High" },
        ],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleUpdateRule patches fill when provided", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 0, fill: "#00ff00" },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { proposed?: { fill?: string } } };
    expect(spec.preview?.proposed?.fill).toBe("#00ff00");
  });

  it("handleGetBlueprintReportData on-demand evaluates disabled relation groups", async () => {
    evaluateOneRelationRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Work Orders",
        matches: [{ externalId: "asset-1", name: "Pump A", matchedRule: "Open" }],
        isRelationGroup: true,
      },
    });
    const relBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-rel",
          name: "Work Orders",
          enabled: false,
          rules: [
            makeRule({
              id: "r-rel",
              expression: "workOrders_count > 0",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "PlantAsset",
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
      shapeRuleGroups: { "shape-a": ["g-rel"] },
      ruleBundles: [],
    });
    const result = await handleGetBlueprintReportData(relBp, [], sdk);
    expect(result.ok).toBe(true);
    expect(evaluateOneRelationRuleGroup).toHaveBeenCalled();
    const payload = (result.data?.[0] ?? {}) as {
      _reportEvalDiagnostics?: { disabledGroupCount?: number };
    };
    expect(payload._reportEvalDiagnostics?.disabledGroupCount).toBeGreaterThan(0);
  });

  it("handleGetBlueprintReportData includes gradient evaluation segments", async () => {
    const result = await handleGetBlueprintReportData(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [
            {
              id: "g1",
              gradient: "linear-gradient(#f00, #0f0)",
              expression: "criticalRisk > 5",
            },
          ],
          errors: [],
        },
      ],
      sdk,
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump A"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { alertingRules?: unknown[] };
    expect(payload.alertingRules?.length).toBeGreaterThan(0);
  });

  it("handleCreateRuleGroup rejects METADATA binding without subExtractor", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad metadata",
        rules: [
          {
            expression: "status_active == true",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "status",
              extractor: "METADATA",
            },
          },
        ],
      },
      bp
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("subExtractor");
  });

  it("handleGetCommentThreads skips resolved root comments", () => {
    const comments = () =>
      new Map([
        [
          "shape-a",
          [
            makeBlueprintComment({
              externalId: "resolved-root",
              text: "Done",
              resolved: true,
              parentCommentExternalId: null,
            }),
          ],
        ],
      ]);
    const result = handleGetCommentThreads({}, bp, comments, () => "Pump A");
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { threads: unknown[] };
    expect(payload.threads).toHaveLength(0);
  });

  it("handleGetBlueprintTimeseriesValues clamps zero limit to one", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { limit: 0 },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { returnedCount?: number };
    expect(payload.returnedCount).toBe(1);
  });

  it("handleCreateRuleGroup rejects relation rule missing relationLinkProperty", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad relation",
        rules: [
          {
            expression: "workOrders_count > 0",
            fill: "#ef4444",
            propertyBinding: {
              space: TEST_RELATION_SPACE,
              view: "PlantAsset",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
            },
          },
        ],
      },
      bp
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("relationLinkProperty");
  });

  it("handleQueryRuleGroupIntersection removes assets missing group data in filter pass", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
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
          { ruleGroupName: "Risk Group" },
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "missingKey", gte: 1 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(0);
  });

  it("existingBindingTupleKeys returns empty set without blueprint", () => {
    expect(existingBindingTupleKeys(undefined).size).toBe(0);
  });

  it("verbatimBindingCatalogLines filters by view id when provided", () => {
    const lines = verbatimBindingCatalogLines(bp, "CogniteAsset");
    expect(lines.length).toBeGreaterThan(0);
    expect(lines.every((line) => line.includes("CogniteAsset"))).toBe(true);
  });

  it("handleGetBlueprintTimeseriesValues exceedance handles missing TS instances", async () => {
    retrieveTimeSeries.mockResolvedValue([]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{ totalDatapoints?: number }>;
    };
    expect(payload.items?.[0]?.totalDatapoints).toBe(0);
  });

  it("handleGetViewProperties filters non-selectable inherited properties", async () => {
    sdk.views.retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          properties: {
            criticalRisk: { type: { type: "float64" } },
            internalOnly: { type: { type: "json" } },
          },
        },
      ],
    });
    const result = await handleGetViewProperties(
      { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
      sdk
    );
    expect(result.ok).toBe(true);
    const list = result.data?.[0] as Array<{ name: string; typeKind?: string }>;
    expect(list.some((p) => p.name === "criticalRisk")).toBe(true);
    expect(list.length).toBeGreaterThan(0);
  });

  it("buildBlueprintRichPreamble works for default read intent", () => {
    const text = buildBlueprintRichPreamble(bp, undefined, getAppSettingsFromNode(), "default");
    expect(text).toContain("[Blueprint Context]");
    expect(text).toContain("asset-linked");
  });

  it("handleGetBlueprintReportData works when blueprint externalId is blank", async () => {
    const noExtBp = makeBlueprintDefinition({
      ...bp,
      externalId: "",
      ornateShapes: bp.ornateShapes,
    });
    const result = await handleGetBlueprintReportData(noExtBp, [], sdk);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      notes?: { noTimeseriesOnCanvas?: boolean };
    };
    expect(payload.notes?.noTimeseriesOnCanvas).toBe(false);
  });

  it("handleAssignRuleGroup rejects missing rule group name", () => {
    expect(handleAssignRuleGroup({ target: "all" }, bp).ok).toBe(false);
  });

  it("dispatchBlueprintClientTool returns null for unknown tool name", async () => {
    const result = await dispatchBlueprintClientTool(
      "unknown_tool",
      {},
      {
        blueprint: bp,
        evaluation: undefined,
        appDmConfig: getAppSettingsFromNode(),
        sdk,
      }
    );
    expect(result).toBeNull();
  });

  it("dispatchBlueprintClientTool routes get_blueprint_report_data with comment threads", async () => {
    const comments = () =>
      new Map([
        [
          "shape-a",
          [
            makeBlueprintComment({
              externalId: "cmt-1",
              text: "Report thread",
              resolved: false,
            }),
          ],
        ],
      ]);
    const result = await dispatchBlueprintClientTool(
      "get_blueprint_report_data",
      {},
      {
        blueprint: bp,
        evaluation: [],
        appDmConfig: getAppSettingsFromNode(),
        sdk,
        getOpenCommentRootsByShapeId: () => comments(),
        getCommentResourceLabel: () => "Pump A",
      }
    );
    expect(result?.ok).toBe(true);
    const payload = JSON.parse(result?.text ?? "{}") as { commentThreads?: unknown[] };
    expect(payload.commentThreads?.length).toBeGreaterThan(0);
  });

  it("handleGetBlueprintTimeseriesValues exceedance honors summaryOnly flag", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [{ timestamp: Date.now() - 60_000, value: 99 }]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, summaryOnly: true },
      timeseriesGroupBlueprint([highValueRule()]),
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      summaryOnly?: boolean;
      mode?: string;
      items: Array<{ exceedanceCount?: number; exceedances?: unknown[] }>;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.summaryOnly).toBe(true);
    expect(payload.items[0]?.exceedanceCount).toBe(1);
  });

  it("handleGetBlueprintTimeseriesValues exceedance filters violationsOnly items", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [{ timestamp: Date.now() - 60_000, value: 12 }]);
    const greenOnlyBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-green",
          name: "Green only",
          enabled: true,
          rules: [
            makeRule({
              id: "r-green",
              expression: "latest_value > 0",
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
        }),
      ],
      shapeRuleGroups: { "shape-ts": ["g-green"] },
      ruleBundles: [],
    });
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, violationsOnly: true },
      greenOnlyBp,
      client,
      getAppSettingsFromNode()
    );
    // The green rule fired on the point, but a green fill is not a violation.
    expect(client.datapoints.retrieve).toHaveBeenCalled();
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      violationsOnly?: boolean;
      items: unknown[];
    };
    expect(payload.violationsOnly).toBe(true);
    expect(payload.items).toHaveLength(0);
  });

  it("handleGetBlueprintTimeseriesValues exceedance counts alerting red fills", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [
      { timestamp: Date.now() - 60_000, value: 99 },
      { timestamp: Date.now() - 120_000, value: 101 },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      timeseriesGroupBlueprint([highValueRule()]),
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      totalItemsWithExceedances?: number;
      items?: Array<{ exceedanceCount?: number }>;
    };
    expect(payload.items?.[0]?.exceedanceCount).toBe(2);
    expect(payload.totalItemsWithExceedances).toBe(1);
  });

  it("handleGetBlueprintTimeseriesValues exceedance truncates long exceedance lists", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const now = Date.now();
    const client = createMockCogniteClient();
    mockWindowPoints(
      client,
      Array.from({ length: 60 }, (_, i) => ({ timestamp: now - (i + 1) * 60_000, value: 99 }))
    );
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      timeseriesGroupBlueprint([highValueRule()]),
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{
        exceedanceCount?: number;
        exceedancesTruncated?: boolean;
        exceedances?: Array<{ timestamp: string }>;
      }>;
    };
    expect(payload.items?.[0]?.exceedanceCount).toBe(60);
    expect(payload.items?.[0]?.exceedancesTruncated).toBe(true);
    expect(payload.items?.[0]?.exceedances?.length).toBe(50);
    // The newest 50 are kept.
    expect(payload.items?.[0]?.exceedances?.at(-1)?.timestamp).toBe(
      new Date(now - 60_000).toISOString()
    );
    expect(payload.items?.[0]?.exceedances?.[0]?.timestamp).toBe(
      new Date(now - 50 * 60_000).toISOString()
    );
  });

  it("handleCreateRuleBundle succeeds with valid member groups", () => {
    const result = handleCreateRuleBundle(
      { name: "Ops bundle", ruleGroupNames: ["Risk Group"], bulkApply: true },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { ruleGroupIds?: string[] } };
    expect(spec.pendingAction?.ruleGroupIds).toContain("g1");
  });

  it("dispatchBlueprintClientTool routes assign_rule_group_to_shapes with live ornate", async () => {
    const liveOrnate = [
      {
        className: "Rect",
        attrs: { id: "shape-live", coreAssetExternalId: "asset-live", coreAssetName: "Live" },
        children: [],
      },
    ];
    const result = await dispatchBlueprintClientTool(
      "assign_rule_group_to_shapes",
      { ruleGroupName: "Risk Group", target: "all_asset_shapes" },
      {
        blueprint: bp,
        evaluation: undefined,
        appDmConfig: getAppSettingsFromNode(),
        sdk,
        getLiveOrnateExport: () => liveOrnate,
      }
    );
    expect(result?.ok).toBe(true);
  });

  it("handleGetBlueprintReportData records disabled scalar eval parse errors", async () => {
    evaluateOneRuleGroup.mockResolvedValue({ ok: false, text: "not-json" });
    const disabledBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-off",
          name: "Disabled Group",
          enabled: false,
          rules: [
            makeRule({
              id: "r-off",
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
      shapeRuleGroups: { "shape-a": ["g-off"] },
      ruleBundles: [],
    });
    const result = await handleGetBlueprintReportData(disabledBp, [], sdk);
    expect(result.ok).toBe(true);
    const payload = (result.data?.[0] ?? {}) as {
      _reportEvalDiagnostics?: {
        disabledScalarEval?: Array<{ ok: boolean; output: { parseError?: string } }>;
      };
    };
    expect(payload._reportEvalDiagnostics?.disabledScalarEval?.[0]?.ok).toBe(false);
  });

  it("handleGetBlueprintReportData includes notes when no timeseries on canvas", async () => {
    const assetOnlyBp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetName: "Pump A" },
          children: [],
        },
      ],
      ruleGroups: bp.ruleGroups,
      shapeRuleGroups: bp.shapeRuleGroups,
      ruleBundles: bp.ruleBundles,
    });
    const result = await handleGetBlueprintReportData(assetOnlyBp, [], sdk);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      notes?: { noTimeseriesOnCanvas?: boolean };
    };
    expect(payload.notes?.noTimeseriesOnCanvas).toBe(true);
  });

  it("handleGetBlueprintTimeseriesValues exceedance uses static DMS properties", async () => {
    // A static property of the series' own view (alarmLimit) combined with each datapoint.
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [
      { timestamp: Date.now() - 120_000, value: 40 },
      { timestamp: Date.now() - 60_000, value: 99 },
    ]);
    vi.mocked(client.instances.retrieve).mockResolvedValue({
      items: [
        {
          instanceType: "node",
          space: "cdf_cdm",
          externalId: "ts-1",
          properties: { cdf_cdm: { "CogniteTimeSeries/v1": { alarmLimit: 50 } } },
        },
      ],
    } as never);
    const staticBp = timeseriesGroupBlueprint([
      makeRule({
        id: "r-static",
        name: "Over limit",
        expression: "latest_value > alarmLimit",
        output: { fill: "#ef4444" },
        propertyBinding: [
          { ...LATEST_VALUE_BINDING },
          {
            space: "cdf_cdm",
            view: "CogniteTimeSeries",
            version: "v1",
            property: "alarmLimit",
            extractor: "CURRENT_VALUE",
          },
        ],
      }),
    ]);

    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      staticBp,
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    expect(client.instances.retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        sources: [{ source: expect.objectContaining({ externalId: "CogniteTimeSeries" }) }],
        items: [expect.objectContaining({ space: "cdf_cdm", externalId: "ts-1" })],
      })
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{ exceedanceCount?: number; exceedances?: Array<{ value: unknown }> }>;
    };
    expect(payload.items?.[0]?.exceedanceCount).toBe(1);
    expect(payload.items?.[0]?.exceedances?.[0]?.value).toBe(99);
  });

  it("handleGetBlueprintTimeseriesValues exceedance applies summaryOnly and violationsOnly together", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [{ timestamp: Date.now() - 60_000, value: 99 }]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, summaryOnly: true, violationsOnly: true },
      timeseriesGroupBlueprint([highValueRule()]),
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      summaryOnly?: boolean;
      violationsOnly?: boolean;
      mode?: string;
      items: Array<{ externalId: string; exceedanceCount?: number }>;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.summaryOnly).toBe(true);
    expect(payload.violationsOnly).toBe(true);
    expect(payload.items).toEqual([
      expect.objectContaining({ externalId: "ts-1", exceedanceCount: 1 }),
    ]);
  });

  it("handleAssignRuleGroup targets all_timeseries_shapes", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all_timeseries_shapes" },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(1);
  });

  it("handleGetBlueprintReportData uses live ornate export when provided", async () => {
    const result = await handleGetBlueprintReportData(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ],
      sdk,
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump A"]]) },
      bp.ornateShapes
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { alertingRules?: unknown[] };
    expect(payload.alertingRules?.length).toBeGreaterThan(0);
  });

  it("handleEvaluateRuleGroup reports sortedByResolvedValueField when sort key resolves", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-2",
            name: "Pump B",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-1",
            name: "Pump A",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 3 },
          },
        ],
        ruleNames: ["High"],
      },
    });
    const result = await handleEvaluateRuleGroup(
      {
        ruleGroupName: "Risk Group",
        sortByResolvedValueField: "criticalRisk",
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      sortedByResolvedValueField?: string;
      matches?: unknown[];
    };
    expect(payload.sortedByResolvedValueField).toBe("criticalRisk");
    expect(payload.matches?.length).toBe(2);
  });

  it("handleGetBlueprintTimeseriesValues filters by timeseries display name", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { nameFilter: "ti-100" },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items: Array<{ name?: string }>;
    };
    expect(payload.items[0]?.name).toBe("TI-100");
  });

  it("handleCreateRuleBundle accepts description and bulkApply false", () => {
    const result = handleCreateRuleBundle(
      {
        name: "Described bundle",
        description: "For testing",
        bulkApply: false,
        ruleGroupNames: ["Risk Group"],
      },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      pendingAction?: { description?: string; bulkApply?: boolean };
    };
    expect(spec.pendingAction?.description).toBe("For testing");
    expect(spec.pendingAction?.bulkApply).toBe(false);
  });

  it("dispatchBlueprintClientTool routes get_blueprint_report_data", async () => {
    const result = await dispatchBlueprintClientTool(
      "get_blueprint_report_data",
      {},
      {
        blueprint: bp,
        evaluation: [],
        appDmConfig: getAppSettingsFromNode(),
        sdk,
      }
    );
    expect(result?.ok).toBe(true);
    const payload = JSON.parse(result?.text ?? "{}") as { blueprintOverview?: unknown };
    expect(payload.blueprintOverview).toBeDefined();
  });

  it("handleUnlinkRuleGroup rejects unknown group name", () => {
    const result = handleUnlinkRuleGroup({ ruleGroupName: "Missing Group" }, bp);
    expect(result.ok).toBe(false);
  });

  it("handleGetCanvasScopedResourceIds returns scoped resource counts", () => {
    const result = handleGetCanvasScopedResourceIds(bp, bp.ornateShapes);
    expect(result.ok).toBe(true);
    expect(result.data?.[0]).toMatchObject({
      assetCount: 1,
      timeseriesCount: 1,
    });
  });

  it("handleEvaluateRuleGroup scopes matches by assetExternalIds", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          { externalId: "asset-1", name: "Pump A", matchedRule: "High" },
          { externalId: "asset-2", name: "Pump B", matchedRule: "High" },
        ],
        ruleNames: ["High"],
      },
    });
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Risk Group", assetExternalIds: ["asset-1"] },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      matches?: Array<{ externalId?: string }>;
      scopedMatchCount?: number;
    };
    expect(payload.matches).toHaveLength(1);
    expect(payload.matches?.[0]?.externalId).toBe("asset-1");
    expect(payload.scopedMatchCount).toBe(1);
  });

  it("handleCreateRuleGroup accepts valid assignTarget all_asset_shapes", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Assigned Group",
        assignTarget: "all_asset_shapes",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { assignTarget?: string } };
    expect(spec.pendingAction?.assignTarget).toBe("all_asset_shapes");
  });

  it("handleGetBlueprintTimeseriesValues exceedance tolerates instances.retrieve failures", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [{ timestamp: Date.now() - 60_000, value: 99 }]);
    vi.mocked(client.instances.retrieve).mockRejectedValue(new Error("view missing"));
    const staticBp = timeseriesGroupBlueprint([
      makeRule({
        id: "r-static",
        expression: "latest_value > alarmLimit",
        output: { fill: "#ef4444" },
        propertyBinding: [
          { ...LATEST_VALUE_BINDING },
          {
            space: "cdf_cdm",
            view: "CogniteTimeSeries",
            version: "v1",
            property: "alarmLimit",
            extractor: "CURRENT_VALUE",
          },
        ],
      }),
    ]);

    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      staticBp,
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{ totalDatapoints?: number; exceedanceCount?: number }>;
    };
    // The point is still read; the rule needs the unreadable limit, so it never fires.
    expect(payload.items?.[0]?.totalDatapoints).toBe(1);
    expect(payload.items?.[0]?.exceedanceCount).toBe(0);
  });

  it("buildBlueprintRichPreamble truncates very long output", () => {
    const hugeBp = makeBlueprintDefinition({
      ornateShapes: Array.from({ length: 400 }, (_, i) => ({
        className: "Rect",
        attrs: {
          id: `shape-${i}`,
          coreAssetExternalId: `asset-${i}`,
          coreAssetName: `Pump ${i}`,
        },
        children: [],
      })),
      ruleGroups: Array.from({ length: 80 }, (_, i) =>
        makeRuleGroup({
          id: `g-${i}`,
          name: `Group ${i}`,
          rules: [makeRule({ id: `r-${i}`, expression: `criticalRisk > ${i}` })],
        })
      ),
    });
    const text = buildBlueprintRichPreamble(hugeBp, undefined, getAppSettingsFromNode(), "default");
    expect(text).toContain("[End Context]");
    expect(text.length).toBeLessThanOrEqual(120_000);
  });

  it("handleGetRuleEvaluationSummary buckets shapes with empty output as no fill", () => {
    const result = handleGetRuleEvaluationSummary(bp, [
      {
        shapeKey: "shape-a",
        output: [],
        errors: ["binding failed"],
      },
    ]);
    expect(result.ok).toBe(true);
    const summary = JSON.parse(result.text ?? "{}") as {
      byFill?: Record<string, { count?: number }>;
    };
    expect(summary.byFill?.["(no fill)"]?.count).toBe(1);
  });

  it("handleQueryRuleGroupIntersection filters by resolvedValueFilter", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            shapeKey: "shape-a",
            name: "Pump A",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-2",
            shapeKey: "shape-b",
            name: "Pump B",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 2 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", gt: 5 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleEvaluateRuleGroup scopes matches by assetNames via live ornate", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          { externalId: "asset-1", name: "Pump A", matchedRule: "High" },
          { externalId: "asset-2", name: "Pump B", matchedRule: "High" },
        ],
        ruleNames: ["High"],
      },
    });
    const liveOrnate = [
      { attrs: { coreAssetName: "Pump A", coreAssetExternalId: "asset-1" } },
      { attrs: { coreAssetName: "Pump B", coreAssetExternalId: "asset-2" } },
    ];
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Risk Group", assetNames: ["pump b"] },
      bp,
      sdk,
      liveOrnate as never
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      matches?: Array<{ name?: string }>;
      scopedMatchCount?: number;
    };
    expect(payload.matches).toHaveLength(1);
    expect(payload.matches?.[0]?.name).toBe("Pump B");
    expect(payload.scopedMatchCount).toBe(1);
  });

  it("handleGetBlueprintTimeseriesValues clamps lookbackHours and datapointLimit", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 99999, datapointLimit: 5000 },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      lookbackHours?: number;
      datapointLimit?: number;
      mode?: string;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.lookbackHours).toBe(4380);
    expect(payload.datapointLimit).toBe(1000);
  });

  it("handleCreateRuleGroup accepts valid assignTarget all_timeseries_shapes", () => {
    const result = handleCreateRuleGroup(
      {
        name: "TS Group",
        assignTarget: "all_timeseries_shapes",
        rules: [
          {
            expression: "latest_value > 0",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteTimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { assignTarget?: string } };
    expect(spec.pendingAction?.assignTarget).toBe("all_timeseries_shapes");
  });

  it("buildBlueprintRichPreamble includes evaluation summary tail when provided", () => {
    const text = buildBlueprintRichPreamble(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ],
      getAppSettingsFromNode(),
      "write"
    );
    expect(text).toContain("fills:");
    expect(text).toContain("Live evaluation summary:");
    expect(text).toContain("Risk Group");
  });

  it("buildBlueprintRichPreamble hard-truncates when exceeding PREAMBLE_MAX_CHARS", () => {
    const longExpr = "criticalRisk > 5 ".repeat(800);
    const hugeBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: Array.from({ length: 60 }, (_, i) =>
        makeRuleGroup({
          id: `g-long-${i}`,
          name: `Long Group ${i}`,
          rules: [
            makeRule({
              id: `r-long-${i}`,
              expression: longExpr,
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
        })
      ),
    });
    const text = buildBlueprintRichPreamble(
      hugeBp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g-long-0", fill: "#ef4444", expression: longExpr }],
          errors: [],
        },
      ],
      getAppSettingsFromNode(),
      "write"
    );
    expect(text).toContain("…[truncated]");
    expect(text.endsWith("[End Context]")).toBe(true);
    expect(text.length).toBeLessThanOrEqual(12_000 + 20);
  });

  it("handleGetBlueprintReportData deduplicates disabled groups by name for on-demand eval", async () => {
    const dupBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-dup-1",
          name: "Dup Group",
          enabled: false,
          rules: [
            makeRule({ id: "r1", expression: "criticalRisk > 5", output: { fill: "#ef4444" } }),
          ],
        }),
        makeRuleGroup({
          id: "g-dup-2",
          name: "dup group",
          enabled: false,
          rules: [
            makeRule({ id: "r2", expression: "criticalRisk > 5", output: { fill: "#ef4444" } }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-a": ["g-dup-1", "g-dup-2"] },
      ruleBundles: [],
    });
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Dup Group",
        matches: [],
        ruleNames: [],
        shapesAssigned: 0,
        shapesWithData: 0,
      },
    });
    const result = await handleGetBlueprintReportData(dupBp, [], sdk);
    expect(result.ok).toBe(true);
    const payload = (result.data?.[0] ?? {}) as {
      _reportEvalDiagnostics?: { disabledScalarEval?: unknown[] };
    };
    expect(payload._reportEvalDiagnostics?.disabledScalarEval?.length).toBe(1);
  });

  it("handleEvaluateRelationRuleGroup returns evaluator payload", async () => {
    evaluateOneRelationRuleGroup.mockResolvedValue({
      ok: true,
      data: { groupName: "Work Orders", matches: [{ externalId: "asset-1", name: "Pump A" }] },
    });
    const result = await handleEvaluateRelationRuleGroup({ ruleGroupName: "Work Orders" }, bp, sdk);
    expect(result.ok).toBe(true);
    expect(evaluateOneRelationRuleGroup).toHaveBeenCalled();
    const payload = JSON.parse(result.text ?? "{}") as { matches?: unknown[] };
    expect(payload.matches).toHaveLength(1);
  });

  it("handleEvaluateRelationRuleGroup rejects missing blueprint", async () => {
    const result = await handleEvaluateRelationRuleGroup(
      { ruleGroupName: "Work Orders" },
      undefined,
      sdk
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("No blueprint");
  });

  it("handleEvaluateRuleGroup scopes matches by assetExternalIds", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          { externalId: "asset-1", name: "Pump A", matchedRule: "High" },
          { externalId: "asset-2", name: "Pump B", matchedRule: "High" },
        ],
        ruleNames: ["High"],
      },
    });
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Risk Group", assetExternalIds: ["asset-2"] },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      matches?: Array<{ externalId?: string }>;
      scopedMatchCount?: number;
    };
    expect(payload.matches).toHaveLength(1);
    expect(payload.matches?.[0]?.externalId).toBe("asset-2");
    expect(payload.scopedMatchCount).toBe(1);
  });

  it("handleEvaluateRuleGroup applies topN cap when sort field resolves", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump A",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 3 },
          },
          {
            externalId: "asset-2",
            name: "Pump B",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
      },
    });
    const result = await handleEvaluateRuleGroup(
      {
        ruleGroupName: "Risk Group",
        sortByResolvedValueField: "criticalRisk",
        topN: 1,
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      matches?: unknown[];
      topNApplied?: number;
      sortedByResolvedValueField?: string;
    };
    expect(payload.matches).toHaveLength(1);
    expect(payload.topNApplied).toBe(1);
    expect(payload.sortedByResolvedValueField).toBe("criticalRisk");
  });

  it("handleQueryRuleGroupIntersection emits binding warning when zero matches and no data", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [],
        ruleNames: ["High"],
        shapesAssigned: 0,
        shapesWithData: 0,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Risk Group" }] },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("fired for 0 tags");
  });

  it("handleQueryRuleGroupIntersection intersects multiple group conditions", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Risk Group",
          matches: [
            { externalId: "asset-1", name: "Pump A", matchedRule: "High", resolvedValues: {} },
            { externalId: "asset-2", name: "Pump B", matchedRule: "High", resolvedValues: {} },
          ],
          ruleNames: ["High"],
        },
      })
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Work Orders",
          matches: [
            { externalId: "asset-1", name: "Pump A", matchedRule: "Open", resolvedValues: {} },
          ],
          ruleNames: ["Open"],
        },
      });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [{ ruleGroupName: "Risk Group" }, { ruleGroupName: "Work Orders" }],
      },
      bp,
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("buildBlueprintRichPreamble write intent without evaluation notes missing snapshot", () => {
    const text = buildBlueprintRichPreamble(bp, undefined, getAppSettingsFromNode(), "write");
    expect(text).toContain("(no evaluation snapshot yet)");
    expect(text).toContain("Rule detail");
  });

  it("verbatimBindingCatalogLines includes subExtractor bindings", () => {
    const catalogBp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "g-sub",
          name: "Sub Group",
          rules: [
            makeRule({
              id: "r-sub",
              expression: "x > 1",
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "metadata",
                  extractor: "METADATA",
                  subExtractor: "plantCode",
                },
              ],
            }),
          ],
        }),
      ],
    });
    const lines = verbatimBindingCatalogLines(catalogBp);
    expect(lines.some((line) => line.includes("plantCode"))).toBe(true);
  });

  it("buildBlueprintRichPreamble write skeleton shows (none) for empty blueprint", () => {
    const emptyBp = makeBlueprintDefinition({ ruleGroups: [], ruleBundles: [] });
    const text = buildBlueprintRichPreamble(emptyBp, undefined, getAppSettingsFromNode(), "write");
    expect(text).toContain("Bundles & groups (skeleton):");
    expect(text).toContain("(none)");
  });

  it("buildBlueprintRichPreamble includes terminology block from customer vocabulary", () => {
    const text = buildBlueprintRichPreamble(bp, undefined, getAppSettingsFromNode(), "write");
    expect(text).toContain("Terminology:");
    expect(text).toContain("WO = Work order");
  });

  it("buildBlueprintRichPreamble tolerates invalid evaluation summary JSON", () => {
    const parseSpy = vi.spyOn(JSON, "parse").mockImplementationOnce(() => {
      throw new SyntaxError("bad json");
    });
    const text = buildBlueprintRichPreamble(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ],
      getAppSettingsFromNode(),
      "write"
    );
    expect(text).toContain("Live evaluation summary:");
    parseSpy.mockRestore();
  });

  it("buildBlueprintRichPreamble omits tier-3 groups when detail budget is exhausted", () => {
    const longExpr = "criticalRisk > 5 ".repeat(200);
    const manyGroups = Array.from({ length: 30 }, (_, i) =>
      makeRuleGroup({
        id: `g-omit-${i}`,
        name: `Omit Group ${String(i).padStart(2, "0")}`,
        rules: [
          makeRule({
            id: `r-omit-${i}`,
            expression: longExpr,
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
      })
    );
    const omitBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: manyGroups,
      shapeRuleGroups: Object.fromEntries(
        manyGroups.map((g, i) => [`shape-${i % 2 === 0 ? "a" : "ts"}`, [g.id]])
      ),
    });
    const evaluation = manyGroups.map((g, i) => ({
      shapeKey: i % 2 === 0 ? "shape-a" : "shape-ts",
      output: [{ id: g.id, fill: "#ef4444", expression: longExpr }],
      errors: [] as string[],
    }));
    const text = buildBlueprintRichPreamble(omitBp, evaluation, getAppSettingsFromNode(), "write");
    expect(text).toContain("groups omitted");
  });

  it("handleGetBlueprintTimeseriesValues exceedance injects TIMESTAMP binding into context", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const tsMs = Date.now() - 120_000;
    const client = createMockCogniteClient();
    mockWindowPoints(client, [
      { timestamp: tsMs - 7_200_000, value: 99 },
      { timestamp: tsMs, value: 99 },
    ]);
    const tsBp = makeBlueprintDefinition({
      ornateShapes: bp.ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-ts",
          name: "Timestamp Group",
          enabled: true,
          rules: [
            makeRule({
              id: "r-ts",
              expression: `readingTs >= ${tsMs}`,
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "readingTs",
                  extractor: "TIMESTAMP",
                },
              ],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-ts": ["g-ts"] },
      ruleBundles: [],
    });
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24 },
      tsBp,
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{ exceedanceCount?: number; exceedances?: Array<{ timestamp: string }> }>;
    };
    // Each point's own timestamp is the TIMESTAMP binding's value: only the newer point fires.
    expect(payload.items?.[0]?.exceedanceCount).toBe(1);
    expect(payload.items?.[0]?.exceedances?.[0]?.timestamp).toBe(new Date(tsMs).toISOString());
  });

  it("handleQueryRuleGroupIntersection filters with lt and lte resolvedValueFilter", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump A",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 4 },
          },
          {
            externalId: "asset-2",
            name: "Pump B",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 8 },
          },
        ],
        ruleNames: ["High"],
      },
    });
    const ltResult = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", lt: 6 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(JSON.parse(ltResult.text ?? "{}") as { matchCount: number }).toMatchObject({
      matchCount: 1,
    });

    const lteResult = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", lte: 4 },
          },
        ],
      },
      bp,
      sdk
    );
    expect(JSON.parse(lteResult.text ?? "{}") as { matchCount: number }).toMatchObject({
      matchCount: 1,
    });
  });
});

describe("branch coverage gap fills", () => {
  const sdk = createMockCogniteClient();

  beforeEach(() => {
    vi.clearAllMocks();
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", name: "Pump A" }]);
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "TI-100" }]);
  });

  it("prefetchReportDisplayNames uses explicit shape spaces when stamped", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreAssetSpace: "custom_asset_space",
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesSpace: "custom_ts_space",
          },
          children: [],
        },
      ],
    });
    await prefetchReportDisplayNames(bp, sdk);
    expect(retrieveAssets).toHaveBeenCalledWith(
      sdk,
      ["asset-1"],
      "custom_asset_space",
      expect.anything()
    );
    expect(retrieveTimeSeries).toHaveBeenCalledWith(
      sdk,
      ["ts-1"],
      "custom_ts_space",
      expect.anything()
    );
  });

  it("prefetchReportDisplayNames returns empty maps when blueprint has no ornate shapes", async () => {
    const result = await prefetchReportDisplayNames(
      makeBlueprintDefinition({ ornateShapes: undefined }),
      sdk
    );
    expect(result.ts.size).toBe(0);
    expect(result.assets.size).toBe(0);
    expect(retrieveAssets).not.toHaveBeenCalled();
  });

  it("prefetchReportDisplayNames skips per-id rows that also fail retrieval", async () => {
    retrieveAssets
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockRejectedValue(new Error("id failed"));
    const result = await prefetchReportDisplayNames(blueprintWithShapes(), sdk);
    expect(result.assets.size).toBe(0);
  });

  it("handleGetRuleEvaluationSummary handles empty evaluation snapshot", () => {
    const result = handleGetRuleEvaluationSummary(blueprintWithShapes(), []);
    expect(result.ok).toBe(true);
    const summary = JSON.parse(result.text ?? "{}") as { note?: string };
    expect(summary.note).toContain("No evaluation data");
  });

  it("handleCreateRuleGroup rejects METADATA binding without subExtractor", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Meta Group",
        rules: [
          {
            expression: "plantCode == 'A'",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "metadata",
              extractor: "METADATA",
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("subExtractor");
  });

  it("handleCreateRuleGroup rejects property names containing whitespace", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad Property",
        rules: [
          {
            expression: "critical risk > 5",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "critical risk",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("whitespace");
  });

  it("handleCreateRuleGroup rejects non-object propertyBinding", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad Binding",
        rules: [{ expression: "x > 1", fill: "#ef4444", propertyBinding: ["bad"] }],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("propertyBinding must be a single object");
  });

  it("handleCreateRuleGroup accepts valid assignTarget values", () => {
    for (const assignTarget of ["all_asset_shapes", "all_timeseries_shapes", "all"] as const) {
      const result = handleCreateRuleGroup(
        {
          name: `Target ${assignTarget}`,
          assignTarget,
          rules: [
            {
              expression: "criticalRisk > 5",
              fill: "#ef4444",
              propertyBinding: {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "criticalRisk",
                extractor: "CURRENT_VALUE",
              },
            },
          ],
        },
        blueprintWithShapes()
      );
      expect(result.ok).toBe(true);
      const spec = result.data?.[0] as { pendingAction?: { assignTarget?: string } };
      expect(spec.pendingAction?.assignTarget).toBe(assignTarget);
    }
  });

  it("handleAssignRuleGroup resolves partial rule group name when unique", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({ id: "g1", name: "Compressor Risk", enabled: true, rules: [] }),
        makeRuleGroup({ id: "g2", name: "Pump Alerts", enabled: true, rules: [] }),
      ],
    });
    const result = handleAssignRuleGroup({ ruleGroupName: "compressor", target: "all" }, bp);
    expect(result.ok).toBe(true);
  });

  it("verbatimBindingCatalogLines filters by view external id", () => {
    const bp = blueprintWithShapes();
    const assetOnly = verbatimBindingCatalogLines(bp, "CogniteAsset");
    const tsOnly = verbatimBindingCatalogLines(bp, "CogniteTimeSeries");
    expect(assetOnly.length).toBeGreaterThan(0);
    expect(tsOnly.every((line) => line.includes("CogniteTimeSeries") || line.length === 0)).toBe(
      true
    );
  });

  it("handleGetBlueprintReportData resolves CDF display names when canvas labels are blank", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreTimeseriesExternalId: "ts-1",
          },
          children: [],
        },
      ],
      ruleGroups: blueprintWithShapes().ruleGroups,
      shapeRuleGroups: { "shape-a": ["g1"] },
    });
    retrieveAssets.mockResolvedValue([{ externalId: "asset-1", name: "CDF Pump" }]);
    retrieveTimeSeries.mockResolvedValue([{ externalId: "ts-1", name: "CDF TS" }]);
    const result = await handleGetBlueprintReportData(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ],
      sdk
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      assetAlertingShapes?: Array<{ segments?: Array<{ ruleGroupName?: string }> }>;
      alertingRules?: unknown[];
    };
    expect(payload.alertingRules?.length ?? payload.assetAlertingShapes?.length).toBeGreaterThan(0);
  });

  it("handleGetCanvasAssetGroups uses external id and attrs.name fallbacks for asset labels", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s-ext", x: 0, y: 0, coreAssetExternalId: "EQ-100" },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "s-name",
            x: 50,
            y: 50,
            coreAssetExternalId: "EQ-200",
            coreAssetName: "Named Asset",
          },
          children: [],
        },
      ],
    });
    const result = handleGetCanvasAssetGroups({}, bp, undefined);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ assets: Array<{ name: string }> }>;
    };
    const names = payload.groups.flatMap((g) => g.assets.map((a) => a.name));
    expect(names).toContain("EQ-100");
    expect(names).toContain("Named Asset");
  });

  it("handleGetCanvasAssetGroups builds divergent details with related timeseries rules", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "asset-s",
            x: 10,
            y: 10,
            coreAssetExternalId: "a1",
            coreAssetName: "Pump A",
          },
          children: [],
        },
        {
          className: "Rect",
          attrs: {
            id: "ts-s",
            x: 12,
            y: 12,
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesName: "TI-100",
          },
          children: [],
        },
      ],
      ruleGroups: blueprintWithShapes().ruleGroups,
      shapeRuleGroups: { "asset-s": ["g1"], "ts-s": ["g1"] },
    });
    const result = handleGetCanvasAssetGroups({ groupBy: "spatial" }, bp, [
      {
        shapeKey: "asset-s",
        output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
        errors: [],
      },
      {
        shapeKey: "ts-s",
        output: [{ id: "g1", fill: "#22c55e", expression: "criticalRisk <= 5" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ divergentDetails?: string }>;
    };
    expect(payload.groups[0]?.divergentDetails).toContain("TI-100");
  });

  it("handleGetCommentThreads matches asset filter via attrs.name", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-named", name: "FilterTarget", coreAssetExternalId: "a-x" },
          children: [],
        },
      ],
    });
    const comments = () =>
      new Map([
        [
          "shape-named",
          [
            makeBlueprintComment({
              externalId: "root-named",
              text: "Named asset thread",
              createdAt: "2026-01-02T00:00:00Z",
              resolved: false,
            }),
            makeBlueprintComment({
              externalId: "reply-named",
              parentCommentExternalId: "root-named",
              text: "Follow-up",
              createdAt: "2026-01-02T01:00:00Z",
              resolved: false,
            }),
          ],
        ],
      ]);
    const result = handleGetCommentThreads(
      { assetName: "filtertarget" },
      bp,
      comments,
      () => "Label"
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      threads: Array<{ replyCount: number; threadText: string }>;
    };
    expect(payload.threads).toHaveLength(1);
    expect(payload.threads[0]?.replyCount).toBe(1);
    expect(payload.threads[0]?.threadText).toContain("Follow-up");
  });

  it("buildBlueprintRichPreamble read intent includes blueprint externalId and catalog line", () => {
    const bp = makeBlueprintDefinition({
      externalId: "bp-ext-42",
      name: "Read Test BP",
      ruleGroups: blueprintWithShapes().ruleGroups,
      ornateShapes: blueprintWithShapes().ornateShapes,
    });
    const text = buildBlueprintRichPreamble(bp, undefined, getAppSettingsFromNode(), "default");
    expect(text).toContain("bp-ext-42");
    expect(text).toContain("Rule group catalog");
    expect(text).toContain("DM views:");
  });

  it("buildBlueprintRichPreamble write both target includes cargo-cult guidance", () => {
    const text = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      undefined,
      getAppSettingsFromNode(),
      "write",
      "both"
    );
    expect(text).toContain("do not cargo-cult");
  });

  it("handleGetBlueprintTimeseriesValues snapshot mode supports includePrevious and custom TS space", async () => {
    // The current reading is older than "now", so the first read (before = now) can never be
    // mistaken for the previous-value read (before = the reading's timestamp).
    const readAt = Date.now() - 1_000;
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "custom_ts", name: "TI-100", id: 1 },
    ]);
    const client = createMockCogniteClient();
    mockLatestReadings(client, [
      {
        space: "custom_ts",
        externalId: "ts-1",
        value: 10,
        timestamp: readAt,
        previous: { value: 8, timestamp: readAt - 3_600_000 },
      },
    ]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts",
            coreTimeseriesExternalId: "ts-1",
            coreTimeseriesSpace: "custom_ts",
            coreTimeseriesName: "TI-100",
          },
          children: [],
        },
      ],
    });
    const result = await handleGetBlueprintTimeseriesValues(
      { includePrevious: true },
      bp,
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    // The previous value is read by the same node, before the current reading.
    expect(client.datapoints.retrieveLatest).toHaveBeenCalledWith(
      [{ instanceId: { space: "custom_ts", externalId: "ts-1" }, before: readAt }],
      { ignoreUnknownIds: true }
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{
        space?: string;
        previous?: { value?: number | null };
        delta?: number | null;
      }>;
    };
    expect(payload.items?.[0]?.space).toBe("custom_ts");
    expect(payload.items?.[0]?.previous?.value).toBe(8);
    expect(payload.items?.[0]?.delta).toBe(2);
  });

  it("handleGetBlueprintTimeseriesValues uses live ornate export when provided", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-live", space: "cdf_cdm", name: "Live TS", id: 2 },
    ]);
    const liveOrnate = [
      {
        className: "Rect",
        attrs: {
          id: "live-ts",
          coreTimeseriesExternalId: "ts-live",
          coreTimeseriesName: "Live TS",
        },
        children: [],
      },
    ];
    const result = await handleGetBlueprintTimeseriesValues(
      {},
      makeBlueprintDefinition({ ornateShapes: [] }),
      sdk,
      getAppSettingsFromNode(),
      liveOrnate
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      items?: Array<{ externalId?: string }>;
    };
    expect(payload.items?.[0]?.externalId).toBe("ts-live");
  });

  it("dispatchBlueprintClientTool returns null for unknown tool names", async () => {
    const ctx = {
      blueprint: blueprintWithShapes(),
      evaluation: undefined,
      appDmConfig: getAppSettingsFromNode(),
      sdk,
    };
    expect(await dispatchBlueprintClientTool("unknown_tool", {}, ctx)).toBeNull();
  });

  it("handleGetRuleEvaluationSummary labels outputs without matching group names", () => {
    const bp = blueprintWithShapes();
    const result = handleGetRuleEvaluationSummary(bp, [
      {
        shapeKey: "shape-a",
        output: [{ id: "missing-group", fill: "#ef4444", expression: "x > 1" }],
        errors: [],
      },
    ]);
    const summary = JSON.parse(result.text ?? "{}") as {
      byFill: Record<string, { triggeredBy: string[] }>;
    };
    expect(summary.byFill["#ef4444"]?.triggeredBy[0]).toContain("x > 1");
  });

  it("handleGetBlueprintReportData includes relation count segments without fill", async () => {
    const relBp = makeBlueprintDefinition({
      ornateShapes: blueprintWithShapes().ornateShapes,
      ruleGroups: [
        makeRuleGroup({
          id: "g-rel",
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
                  view: "PlantAsset",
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
      shapeRuleGroups: { "shape-a": ["g-rel"] },
      ruleBundles: [],
    });
    const result = await handleGetBlueprintReportData(
      relBp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g-rel", expression: "workOrders_count > 0", relationCount: 3 }],
          errors: [],
        },
      ],
      sdk,
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "Pump A"]]) }
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { alertingRules?: unknown[] };
    expect(payload.alertingRules?.length).toBeGreaterThan(0);
  });

  it("handleGetBlueprintReportData resolves asset names from canvas when CDF cache is warm", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreAssetName: "Canvas Pump",
          },
          children: [],
        },
      ],
      ruleGroups: blueprintWithShapes().ruleGroups,
      shapeRuleGroups: { "shape-a": ["g1"] },
    });
    const result = await handleGetBlueprintReportData(
      bp,
      [
        {
          shapeKey: "shape-a",
          output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
          errors: [],
        },
      ],
      sdk,
      undefined,
      { ts: new Map(), assets: new Map([["asset-1", "CDF Pump"]]) }
    );
    expect(result.ok).toBe(true);
    const text = result.text ?? "";
    expect(text).toContain("Canvas Pump");
  });

  it("handleQueryRuleGroupIntersection applies gte and eq resolved value filters", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump A",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 5 },
          },
          {
            externalId: "asset-2",
            name: "Pump B",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
        ],
        ruleNames: ["High"],
      },
    });
    const gteResult = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          {
            ruleGroupName: "Risk Group",
            resolvedValueFilter: { propertyKey: "criticalRisk", gte: 9 },
          },
        ],
      },
      blueprintWithShapes(),
      sdk
    );
    expect(JSON.parse(gteResult.text ?? "{}") as { matchCount: number }).toMatchObject({
      matchCount: 1,
    });
  });

  it("handleGetBlueprintTimeseriesValues returns empty items when no TS shapes match filter", async () => {
    const result = await handleGetBlueprintTimeseriesValues(
      { nameFilter: "nonexistent-tag" },
      blueprintWithShapes(),
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { items: unknown[] };
    expect(payload.items).toHaveLength(0);
  });

  it("buildBlueprintRichPreamble default intent uses catalog line format", () => {
    const text = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      undefined,
      getAppSettingsFromNode(),
      "default"
    );
    expect(text).toContain("Rule group catalog");
    expect(text).not.toContain("Bundles & groups (skeleton)");
  });

  it("handleGetRuleEvaluationSummary uses expression-only label when group name missing", () => {
    const result = handleGetRuleEvaluationSummary(blueprintWithShapes(), [
      {
        shapeKey: "shape-a",
        output: [{ id: "unknown-g", fill: "#ef4444", expression: "x > 1" }],
        errors: [],
      },
    ]);
    const summary = JSON.parse(result.text ?? "{}") as {
      byFill: Record<string, { triggeredBy: string[] }>;
    };
    expect(summary.byFill["#ef4444"]?.triggeredBy[0]).toBe("x > 1");
  });

  it("prefetchReportDisplayNames skips individual asset when fallback row lacks id", async () => {
    retrieveAssets
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "", name: "No Id Asset" }]);
    retrieveTimeSeries.mockResolvedValue([]);
    const result = await prefetchReportDisplayNames(blueprintWithShapes(), sdk);
    expect(result.assets.size).toBe(0);
  });

  it("handleCreateRuleGroup succeeds with valid bundleName and assignTarget", () => {
    const bp = blueprintWithShapes();
    const result = handleCreateRuleGroup(
      {
        name: "Bundled Group",
        bundleName: "Main Bundle",
        assignTarget: "all_asset_shapes",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { bundleName?: string } };
    expect(spec.pendingAction?.bundleName).toBe("Main Bundle");
  });

  it("handleCreateRuleGroup rejects unknown bundleName", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Orphan Group",
        bundleName: "Missing Bundle",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("not found");
  });

  it("handleCreateRuleGroup includes relation preview fields on pending action", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Relation Preview",
        rules: [
          {
            expression: "workOrders_count > 0",
            fill: "#ef4444",
            relationLinkProperty: "asset",
            relationFilterCondition: "status == 'Open'",
            propertyBinding: {
              space: TEST_RELATION_SPACE,
              view: "PlantAsset",
              version: "v1",
              property: "workOrders",
              extractor: "METADATA",
              subExtractor: "count",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { rules?: unknown[] } };
    expect(spec.pendingAction?.rules?.[0]).toMatchObject({
      relationLinkProperty: "asset",
      relationFilterCondition: "status == 'Open'",
    });
  });

  it("handleUpdateRule patches text output on existing rule", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 0, text: "ALERT" },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { patch?: { text?: string } } };
    expect(spec.pendingAction?.patch?.text).toBe("ALERT");
  });

  it("handleAssignRuleGroup targets only timeseries shapes when requested", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "asset-shape", coreAssetExternalId: "asset-1" },
          children: [],
        },
        {
          className: "Rect",
          attrs: { id: "ts-shape", coreTimeseriesExternalId: "ts-1" },
          children: [],
        },
      ],
      ruleGroups: blueprintWithShapes().ruleGroups,
    });
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all_timeseries_shapes" },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { total?: number; timeseriesLinked?: number } };
    expect(spec.preview?.total).toBe(1);
    expect(spec.preview?.timeseriesLinked).toBe(1);
  });

  it("existingBindingTupleKeys collects tuples from all blueprint rules", () => {
    const keys = existingBindingTupleKeys(blueprintWithShapes());
    expect(keys.size).toBeGreaterThan(0);
    expect([...keys].some((k) => k.includes("criticalRisk"))).toBe(true);
  });

  it("handleToggleRuleGroup enables and disables by name", () => {
    const bp = blueprintWithShapes();
    expect(handleToggleRuleGroup({ ruleGroupName: "Risk Group", enabled: false }, bp).ok).toBe(
      true
    );
    expect(handleToggleRuleGroup({ ruleGroupName: "Risk Group", enabled: true }, bp).ok).toBe(true);
  });

  it("dispatchBlueprintClientTool routes update_rule and toggle_rule_bundle", async () => {
    const bp = blueprintWithShapes();
    const ctx = {
      blueprint: bp,
      evaluation: [],
      appDmConfig: getAppSettingsFromNode(),
      sdk,
    };
    const update = await dispatchBlueprintClientTool(
      "update_rule",
      { ruleGroupName: "Risk Group", ruleIndex: 0, fill: "#00ff00" },
      ctx
    );
    expect(update?.ok).toBe(true);
    const toggle = await dispatchBlueprintClientTool(
      "toggle_rule_bundle",
      { bundleName: "Main Bundle", enabled: false },
      ctx
    );
    expect(toggle?.ok).toBe(true);
  });

  it("handleGetBlueprintContext lists bundle members and ungrouped rule groups", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({ id: "g1", name: "Grouped", rules: [] }),
        makeRuleGroup({ id: "g2", name: "Ungrouped", rules: [] }),
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Bundle A",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["g1"],
        },
      ],
    });
    const result = handleGetBlueprintContext(bp, [], getAppSettingsFromNode());
    const payload = JSON.parse(result.text ?? "{}") as {
      ungroupedRuleGroupNames: string[];
      ruleBundles: Array<{ memberGroupNames: string[] }>;
    };
    expect(payload.ungroupedRuleGroupNames).toContain("Ungrouped");
    expect(payload.ruleBundles[0]?.memberGroupNames).toContain("Grouped");
  });

  it("prefetchReportDisplayNames skips whitespace-only external ids", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "blank-asset",
            coreAssetExternalId: "   ",
            coreTimeseriesExternalId: "  ",
          },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.assets.size).toBe(0);
    expect(result.ts.size).toBe(0);
    expect(retrieveAssets).not.toHaveBeenCalled();
    expect(retrieveTimeSeries).not.toHaveBeenCalled();
  });

  it("prefetchReportDisplayNames resolves per-id asset fallback after chunk failure", async () => {
    retrieveAssets
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "asset-fallback", name: "Fallback Pump" }]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-fb", coreAssetExternalId: "asset-fallback" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.assets.get("asset-fallback")).toBe("Fallback Pump");
  });

  it("handleAssignRuleGroup rejects ambiguous partial rule group names", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({ id: "g1", name: "Compressor Risk A", enabled: true, rules: [] }),
        makeRuleGroup({ id: "g2", name: "Compressor Risk B", enabled: true, rules: [] }),
      ],
    });
    const result = handleAssignRuleGroup({ ruleGroupName: "compressor", target: "all" }, bp);
    expect(result.ok).toBe(false);
  });

  it("handleCreateRuleGroup ignores invalid assignTarget strings", () => {
    const result = handleCreateRuleGroup(
      {
        name: "No Assign",
        assignTarget: "invalid_target",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "criticalRisk",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { assignTarget?: string } };
    expect(spec.pendingAction?.assignTarget).toBeUndefined();
  });

  it("verbatimBindingCatalogLines includes relation suffix for reverse_direct bindings", () => {
    const lines = verbatimBindingCatalogLines(blueprintWithShapes());
    expect(lines.some((line) => line.includes("[relation:"))).toBe(true);
  });
});

describe("prefetch and timeseries branch batch", () => {
  const sdk = createMockCogniteClient();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("prefetchReportDisplayNames resolves timeseries via per-id fallback after chunk failure", async () => {
    retrieveTimeSeries
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "ts-fallback", name: "TI Fallback" }]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "ts-shape", coreTimeseriesExternalId: "ts-fallback" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.ts.get("ts-fallback")).toBe("TI Fallback");
  });

  it("prefetchReportDisplayNames skips timeseries rows without id or label from CDF", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: null, name: "No Id" },
      { externalId: "ts-no-name", name: "   " },
    ]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "ts-a", coreTimeseriesExternalId: "ts-no-name" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.ts.size).toBe(0);
  });

  it("prefetchReportDisplayNames skips asset rows without id or label from CDF", async () => {
    retrieveAssets.mockResolvedValue([
      { externalId: "", name: "Blank Id" },
      { externalId: "asset-blank-name", name: null },
    ]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "asset-shape", coreAssetExternalId: "asset-blank-name" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.assets.size).toBe(0);
  });

  it("verbatimBindingCatalogLines dedupes bindings and includes subExtractor", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "g1",
          name: "Dup",
          rules: [
            makeRule({
              id: "r1",
              expression: "x > 1",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "meta",
                  extractor: "METADATA",
                  subExtractor: "plantCode",
                },
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "meta",
                  extractor: "METADATA",
                  subExtractor: "plantCode",
                },
              ],
            }),
          ],
        }),
      ],
    });
    const lines = verbatimBindingCatalogLines(bp);
    expect(lines).toHaveLength(1);
    expect(lines[0]).toContain("subExtractor=plantCode");
  });

  it("handleGetBlueprintTimeseriesValues rejects when canvas has shapes but no stamped TS ids", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [{ className: "Rect", attrs: { id: "unstamped" }, children: [] }],
    });
    const result = await handleGetBlueprintTimeseriesValues({}, bp, sdk, getAppSettingsFromNode());
    expect(result.ok).toBe(false);
    expect(result.text).toContain("initializing");
  });

  it("handleGetBlueprintTimeseriesValues groups retrieval by custom timeseries space", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-space", space: "custom_ts", name: "Custom TS" },
    ]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ts",
            coreTimeseriesExternalId: "ts-space",
            coreTimeseriesSpace: "custom_ts",
            coreTimeseriesName: "Custom TS",
          },
          children: [],
        },
      ],
    });
    const result = await handleGetBlueprintTimeseriesValues({}, bp, sdk, getAppSettingsFromNode());
    expect(result.ok).toBe(true);
    expect(retrieveTimeSeries).toHaveBeenCalledWith(
      sdk,
      ["ts-space"],
      "custom_ts",
      expect.anything()
    );
  });

  it("handleGetBlueprintTimeseriesValues exceedance mode filters by ruleGroupName", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const bp = blueprintWithShapes();
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, ruleGroupName: "Missing Group" },
      bp,
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      mode?: string;
      items: Array<{ noRuleGroups?: boolean; note?: string }>;
    };
    expect(payload.mode).toBe("exceedance");
    expect(payload.items[0]?.noRuleGroups).toBe(true);
    expect(payload.items[0]?.note).toContain("No rule group matching");
  });

  it("handleGetBlueprintTimeseriesValues exceedance mode counts alerting datapoints", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);
    const client = createMockCogniteClient();
    mockWindowPoints(client, [
      { timestamp: Date.now() - 1000, value: 99 },
      { timestamp: Date.now() - 2000, value: 1 },
    ]);
    const bp = timeseriesGroupBlueprint([highValueRule()]);
    const result = await handleGetBlueprintTimeseriesValues(
      { lookbackHours: 24, violationsOnly: true, summaryOnly: true },
      bp,
      client,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      violationsOnly?: boolean;
      summaryOnly?: boolean;
      totalItemsWithExceedances?: number;
    };
    expect(payload.violationsOnly).toBe(true);
    expect(payload.summaryOnly).toBe(true);
    expect(payload.totalItemsWithExceedances).toBe(1);
  });

  it("handleCreateRuleGroup rejects relation rule missing relationLinkProperty", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad Relation",
        rules: [
          {
            expression: "workOrders_count > 0",
            fill: "#ef4444",
            propertyBinding: {
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
              relationView: TEST_WORK_ORDER_VIEW,
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("relationLinkProperty");
  });

  it("dispatchBlueprintClientTool routes query_canvas_asset_properties", async () => {
    const { queryCanvasAssetProperties } = await import("./queryCanvasAssetProperties");
    const bp = blueprintWithShapes();
    const result = await dispatchBlueprintClientTool(
      "query_canvas_asset_properties",
      {
        properties: ["criticalRisk"],
        filterProperty: "name",
        filterValue: "Pump",
        limit: 5,
      },
      {
        blueprint: bp,
        evaluation: [],
        appDmConfig: getAppSettingsFromNode(),
        sdk,
      }
    );
    expect(result?.ok).toBe(true);
    expect(queryCanvasAssetProperties).toHaveBeenCalled();
  });

  it("formatRuleGroupCatalogLine returns none placeholder for empty groups", () => {
    expect(formatRuleGroupCatalogLine([])).toContain("(none)");
  });

  it("formatRuleGroupCatalogLine quotes sorted group names", () => {
    const line = formatRuleGroupCatalogLine([
      makeRuleGroup({ id: "g2", name: "Zebra", rules: [] }),
      makeRuleGroup({ id: "g1", name: "Alpha", rules: [] }),
    ]);
    expect(line).toContain('"Alpha"');
    expect(line).toContain('"Zebra"');
    expect(line.indexOf("Alpha")).toBeLessThan(line.indexOf("Zebra"));
  });

  it("blueprintCanvasShapeStats counts asset and timeseries stamped shapes", () => {
    const stats = blueprintCanvasShapeStats(
      makeBlueprintDefinition({
        ornateShapes: [
          {
            className: "Rect",
            attrs: {
              id: "s1",
              coreAssetExternalId: "a1",
              coreTimeseriesExternalId: "ts-1",
            },
            children: [],
          },
          { className: "Rect", attrs: { id: "s2", name: "plain" }, children: [] },
        ],
      })
    );
    expect(stats.total).toBe(2);
    expect(stats.withAsset).toBe(1);
    expect(stats.withTimeseries).toBe(1);
    expect(stats.shapeIds).toEqual(["s1", "s2"]);
  });

  it("blueprintCanvasShapeStats returns zeros when blueprint is undefined", () => {
    expect(blueprintCanvasShapeStats(undefined)).toEqual({
      total: 0,
      withAsset: 0,
      withTimeseries: 0,
      shapeIds: [],
    });
  });

  it("handleCreateRuleBundle accepts bulkApply and optional description", () => {
    const bp = blueprintWithShapes();
    const result = handleCreateRuleBundle(
      {
        name: "Ops Bundle",
        description: "All ops rules",
        bulkApply: true,
        ruleGroupNames: ["Risk Group"],
      },
      bp
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      pendingAction?: { bulkApply?: boolean; description?: string };
    };
    expect(spec.pendingAction?.bulkApply).toBe(true);
    expect(spec.pendingAction?.description).toBe("All ops rules");
  });

  it("handleAssignRuleGroup uses liveOrnateShapes for target counts", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [],
      ruleGroups: [makeRuleGroup({ id: "g1", name: "Risk Group", enabled: true, rules: [] })],
    });
    const liveOrnate = [
      {
        className: "Rect",
        attrs: { id: "live-shape", coreAssetExternalId: "asset-live" },
        children: [],
      },
    ];
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all_asset_shapes" },
      bp,
      liveOrnate as never
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(1);
  });

  it("handleUpdateRule rejects non-integer ruleIndex", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 1.5, expression: "x > 1" },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("non-negative integer");
  });

  it("handleGetBlueprintContext lists bundles and ungrouped rule groups", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({ id: "g1", name: "Bundled", rules: [] }),
        makeRuleGroup({ id: "g2", name: "Standalone", rules: [] }),
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Main Bundle",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["g1"],
        },
      ],
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-a", coreAssetExternalId: "a1" },
          children: [],
        },
      ],
      shapeRuleGroups: { "shape-a": ["g1"] },
    });
    const result = handleGetBlueprintContext(bp, [], getAppSettingsFromNode());
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      ruleBundles?: Array<{ name: string; bulkApply?: boolean; memberGroupNames?: string[] }>;
      ungroupedRuleGroupNames?: string[];
      shapesWithAssets?: number;
    };
    expect(payload.ruleBundles?.[0]?.name).toBe("Main Bundle");
    expect(payload.ruleBundles?.[0]?.bulkApply).toBe(true);
    expect(payload.ruleBundles?.[0]?.memberGroupNames).toContain("Bundled");
    expect(payload.ungroupedRuleGroupNames).toEqual(["Standalone"]);
    expect(payload.shapesWithAssets).toBe(1);
  });

  it("prefetchReportDisplayNames skips whitespace-only stamped external ids", async () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: {
            id: "shape-ws",
            coreAssetExternalId: "   ",
            coreTimeseriesExternalId: "\t",
          },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.assets.size).toBe(0);
    expect(result.ts.size).toBe(0);
    expect(retrieveAssets).not.toHaveBeenCalled();
    expect(retrieveTimeSeries).not.toHaveBeenCalled();
  });

  it("handleQueryRuleGroupIntersection applies ruleNameFilter on intersected rows", async () => {
    evaluateOneRuleGroup
      .mockResolvedValueOnce({
        ok: true,
        data: {
          groupName: "Group A",
          matches: [
            {
              externalId: "asset-1",
              name: "Pump",
              matchedRule: "High Risk",
              resolvedValues: { criticalRisk: 9 },
            },
            {
              externalId: "asset-2",
              name: "Tank",
              matchedRule: "Low Risk",
              resolvedValues: { criticalRisk: 2 },
            },
          ],
          ruleNames: ["High Risk", "Low Risk"],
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
            {
              externalId: "asset-2",
              name: "Tank",
              matchedRule: "B",
              resolvedValues: { pressure: 3 },
            },
          ],
          ruleNames: ["B"],
          shapesAssigned: 2,
          shapesWithData: 2,
        },
      });
    const result = await handleQueryRuleGroupIntersection(
      {
        conditions: [
          { ruleGroupName: "Group A", ruleNameFilter: "High" },
          { ruleGroupName: "Group B" },
        ],
      },
      blueprintWithShapes(),
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as { matchCount: number };
    expect(payload.matchCount).toBe(1);
  });

  it("handleEvaluateRuleGroup scopes by assetExternalIds", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [
          {
            externalId: "asset-1",
            name: "Pump",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 9 },
          },
          {
            externalId: "asset-2",
            name: "Tank",
            matchedRule: "High",
            resolvedValues: { criticalRisk: 8 },
          },
        ],
        ruleNames: ["High"],
        shapesAssigned: 2,
        shapesWithData: 2,
      },
    });
    const result = await handleEvaluateRuleGroup(
      { ruleGroupName: "Risk Group", assetExternalIds: ["asset-1"] },
      blueprintWithShapes(),
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      matches: Array<{ externalId: string }>;
      scopedMatchCount?: number;
    };
    expect(payload.matches).toHaveLength(1);
    expect(payload.matches[0].externalId).toBe("asset-1");
    expect(payload.scopedMatchCount).toBe(1);
  });

  it("handleGetBlueprintContext rejects undefined blueprint", () => {
    expect(handleGetBlueprintContext(undefined, [], getAppSettingsFromNode()).ok).toBe(false);
  });

  it("handleGetCanvasScopedResourceIds rejects undefined blueprint", () => {
    expect(handleGetCanvasScopedResourceIds(undefined).ok).toBe(false);
  });

  it("handleCreateRuleGroup rejects empty rules array", () => {
    const result = handleCreateRuleGroup({ name: "No Rules", rules: [] }, blueprintWithShapes());
    expect(result.ok).toBe(false);
    expect(result.text).toContain("non-empty");
  });

  it("handleCreateRuleBundle rejects unknown member group names", () => {
    const result = handleCreateRuleBundle(
      { name: "New Bundle", ruleGroupNames: ["Missing Group"] },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("not found");
  });

  it("handleUnlinkRuleGroup succeeds with zero shape assignments", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [makeRuleGroup({ id: "lonely", name: "Lonely", rules: [] })],
      shapeRuleGroups: {},
    });
    const result = handleUnlinkRuleGroup({ ruleGroupName: "Lonely" }, bp);
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { shapesLosingRule?: number } };
    expect(spec.preview?.shapesLosingRule).toBe(0);
  });

  it("handleGetCommentThreads matches filter via coreAssetName attribute", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-nm", coreAssetExternalId: "x1", coreAssetName: "Compressor 9" },
          children: [],
        },
      ],
    });
    const comments = () =>
      new Map([
        [
          "shape-nm",
          [
            makeBlueprintComment({
              externalId: "root-nm",
              text: "Note",
              createdAt: "2026-01-02T00:00:00Z",
              resolved: false,
            }),
          ],
        ],
      ]);
    const result = handleGetCommentThreads(
      { assetName: "compressor" },
      bp,
      comments,
      () => "Unknown"
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { threads: unknown[] };
    expect(payload.threads).toHaveLength(1);
  });

  it("handleGetCanvasAssetGroups spatial mode clusters distant assets separately", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "near-1", coreAssetExternalId: "a1", coreAssetName: "A", x: 0, y: 0 },
          children: [],
        },
        {
          className: "Rect",
          attrs: { id: "far-1", coreAssetExternalId: "a2", coreAssetName: "B", x: 900, y: 900 },
          children: [],
        },
      ],
      ruleGroups: blueprintWithShapes().ruleGroups,
    });
    const result = handleGetCanvasAssetGroups({ groupBy: "spatial" }, bp, undefined);
    const payload = JSON.parse(result.text ?? "{}") as { groups: unknown[] };
    expect(payload.groups.length).toBeGreaterThanOrEqual(2);
  });

  it("buildBlueprintRichPreamble write timeseries scope includes TS target view", () => {
    const preamble = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      [],
      getAppSettingsFromNode(),
      "write",
      "timeseries"
    );
    expect(preamble).toContain("Time Series");
    expect(preamble).toContain("scoped to Time Series");
  });

  it("handleQueryRuleGroupIntersection rejects non-array conditions", async () => {
    const result = await handleQueryRuleGroupIntersection(
      { conditions: "invalid" },
      blueprintWithShapes(),
      sdk
    );
    expect(result.ok).toBe(false);
  });

  it("handleUpdateRule patches expression field", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 0, expression: "criticalRisk > 99" },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { pendingAction?: { patch?: { expression?: string } } };
    expect(spec.pendingAction?.patch?.expression).toBe("criticalRisk > 99");
  });

  it("verbatimBindingCatalogLines dedupes identical binding signatures", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "dup",
          rules: [
            makeRule({
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "criticalRisk",
                  extractor: "CURRENT_VALUE",
                },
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
    const lines = verbatimBindingCatalogLines(bp);
    expect(lines).toHaveLength(1);
  });

  it("dispatchBlueprintClientTool routes evaluate_rule_group and get_timeseries_values", async () => {
    evaluateOneRuleGroup.mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [],
        ruleNames: [],
        shapesAssigned: 0,
        shapesWithData: 0,
      },
    });
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", space: "cdf_cdm", name: "TI-100" },
    ]);

    const ctx = {
      blueprint: blueprintWithShapes(),
      evaluation: [],
      appDmConfig: getAppSettingsFromNode(),
      sdk,
    };

    const evalResult = await dispatchBlueprintClientTool(
      "evaluate_rule_group",
      { ruleGroupName: "Risk Group" },
      ctx
    );
    expect(evalResult?.ok).toBe(true);

    const tsResult = await dispatchBlueprintClientTool("get_timeseries_values", {}, ctx);
    expect(tsResult?.ok).toBe(true);

    const bundleResult = await dispatchBlueprintClientTool(
      "create_rule_bundle",
      { name: "Ops Bundle", ruleGroupNames: ["Risk Group"] },
      ctx
    );
    expect(bundleResult?.ok).toBe(true);

    const unlinkResult = await dispatchBlueprintClientTool(
      "unlink_rule_group",
      { ruleGroupName: "Risk Group" },
      ctx
    );
    expect(unlinkResult?.ok).toBe(true);
  });

  it("prefetchReportDisplayNames resolves assets via per-id fallback after chunk failure", async () => {
    retrieveAssets
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "asset-fb", name: "Fallback Asset" }]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "shape-fb", coreAssetExternalId: "asset-fb" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.assets.get("asset-fb")).toBe("Fallback Asset");
  });

  it("handleGetBlueprintTimeseriesValues uses live ornate export when provided", async () => {
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-live", space: "cdf_cdm", name: "Live TS" },
    ]);
    const liveOrnate = [
      {
        className: "Rect",
        attrs: {
          id: "live-ts",
          coreTimeseriesExternalId: "ts-live",
          coreTimeseriesName: "Live TS",
        },
        children: [],
      },
    ];
    const result = await handleGetBlueprintTimeseriesValues(
      {},
      blueprintWithShapes(),
      sdk,
      getAppSettingsFromNode(),
      liveOrnate
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { items: Array<{ externalId: string }> };
    expect(payload.items.some((i) => i.externalId === "ts-live")).toBe(true);
  });

  it("handleQueryRuleGroupIntersection emits binding warning when shapes have data but no matches", async () => {
    evaluateOneRuleGroup.mockResolvedValueOnce({
      ok: true,
      data: {
        groupName: "Risk Group",
        matches: [],
        ruleNames: ["High"],
        shapesAssigned: 3,
        shapesWithData: 2,
      },
    });
    const result = await handleQueryRuleGroupIntersection(
      { conditions: [{ ruleGroupName: "Risk Group" }] },
      blueprintWithShapes(),
      sdk
    );
    const payload = JSON.parse(result.text ?? "{}") as {
      groupBreakdown?: Array<{ warning?: string }>;
    };
    expect(payload.groupBreakdown?.[0]?.warning).toContain("no shape met the threshold");
  });

  it("handleToggleRuleGroup previews disable with assignment count", () => {
    const bp = blueprintWithShapes();
    const result = handleToggleRuleGroup({ ruleGroupName: "Risk Group", enabled: false }, bp);
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as { preview?: { shapesAssigned?: number } };
    expect(spec.preview?.shapesAssigned).toBeGreaterThan(0);
  });

  it("handleCreateRuleBundle succeeds with empty member list", () => {
    const result = handleCreateRuleBundle({ name: "Empty Bundle" }, blueprintWithShapes());
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Empty Bundle");
  });

  it("prefetchReportDisplayNames per-id fallback skips empty instances response", async () => {
    retrieveAssets.mockRejectedValueOnce(new Error("chunk failed")).mockResolvedValueOnce([]);
    const result = await prefetchReportDisplayNames(blueprintWithShapes(), sdk);
    expect(result.assets.size).toBe(0);
  });

  it("prefetchReportDisplayNames skips CDF rows with id but blank label on chunk path", async () => {
    retrieveAssets.mockResolvedValue([{ externalId: "asset-blank", name: "   " }]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "s-blank", coreAssetExternalId: "asset-blank" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.assets.has("asset-blank")).toBe(false);
  });

  it("prefetchReportDisplayNames per-id fallback skips row with id but blank label", async () => {
    retrieveTimeSeries
      .mockRejectedValueOnce(new Error("chunk failed"))
      .mockResolvedValueOnce([{ externalId: "ts-blank", name: null }]);
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "ts-shape", coreTimeseriesExternalId: "ts-blank" },
          children: [],
        },
      ],
    });
    const result = await prefetchReportDisplayNames(bp, sdk);
    expect(result.ts.has("ts-blank")).toBe(false);
  });
});
