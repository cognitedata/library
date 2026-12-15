import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import {
  makeBlueprintComment,
  makeBlueprintDefinition,
  makeRule,
  makeRuleGroup,
} from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";
import {
  blueprintCanvasShapeStats,
  buildBlueprintRichPreamble,
  dispatchBlueprintClientTool,
  existingBindingTupleKeys,
  formatRuleGroupCatalogLine,
  handleAssignRuleGroup,
  handleCreateRuleBundle,
  handleCreateRuleGroup,
  handleGetBlueprintContext,
  handleGetCanvasAssetGroups,
  handleGetCanvasScopedResourceIds,
  handleGetCommentThreads,
  handleGetRuleEvaluationSummary,
  handleToggleRuleBundle,
  handleToggleRuleGroup,
  handleUnlinkRuleGroup,
  handleUpdateRule,
  verbatimBindingCatalogLines,
} from "./blueprintToolHandlers";

// Static config loader; stubbed to provide fixed customer vocabulary without file or network access.
vi.mock("@/config/loadCustomerConfig", () => ({
  getCustomerVocabulary: () => ({
    abbreviations: [{ term: "WO", definition: "Work order linked to an asset" }],
    rankingHints: [],
    unitMap: [],
  }),
}));

function assetShape(id: string, assetExtId: string, name?: string) {
  return {
    className: "Rect",
    attrs: {
      id,
      x: 10,
      y: 20,
      coreAssetExternalId: assetExtId,
      coreAssetName: name ?? assetExtId,
    },
    children: [],
  };
}

function tsShape(id: string, tsExtId: string, name?: string) {
  return {
    className: "Rect",
    attrs: {
      id,
      x: 50,
      y: 60,
      coreTimeseriesExternalId: tsExtId,
      coreTimeseriesName: name ?? tsExtId,
    },
    children: [],
  };
}

function blueprintWithShapes(): BlueprintDefinition {
  return makeBlueprintDefinition({
    name: "Handler Test BP",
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
      makeRuleGroup({ id: "g2", name: "Zebra Group", enabled: false, rules: [] }),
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
    shapeRuleGroups: { "shape-a": ["g1"] },
    ornateShapes: [
      assetShape("shape-a", "asset-1", "Pump A"),
      tsShape("shape-ts", "ts-1", "TI-100"),
    ],
  });
}

describe("formatRuleGroupCatalogLine", () => {
  it("lists sorted group names for agent catalog", () => {
    const line = formatRuleGroupCatalogLine([
      makeRuleGroup({ name: "Zebra" }),
      makeRuleGroup({ name: "Alpha" }),
    ]);
    expect(line).toContain('"Alpha"');
    expect(line).toContain('"Zebra"');
    expect(line.indexOf("Alpha")).toBeLessThan(line.indexOf("Zebra"));
  });

  it("returns none message when catalog is empty", () => {
    expect(formatRuleGroupCatalogLine([])).toContain("(none)");
  });
});

describe("blueprintCanvasShapeStats", () => {
  it("counts asset and timeseries linked shapes", () => {
    const stats = blueprintCanvasShapeStats(blueprintWithShapes());
    expect(stats.total).toBe(2);
    expect(stats.withAsset).toBe(1);
    expect(stats.withTimeseries).toBe(1);
    expect(stats.shapeIds).toEqual(expect.arrayContaining(["shape-a", "shape-ts"]));
  });

  it("returns zeros when blueprint has no shapes", () => {
    expect(blueprintCanvasShapeStats(undefined)).toEqual({
      total: 0,
      withAsset: 0,
      withTimeseries: 0,
      shapeIds: [],
    });
  });
});

describe("existingBindingTupleKeys", () => {
  it("collects unique binding tuples from all rules", () => {
    const keys = existingBindingTupleKeys(blueprintWithShapes());
    expect(keys.size).toBe(1);
    expect([...keys][0]).toContain("criticalRisk");
  });
});

describe("handleGetCanvasScopedResourceIds", () => {
  it("returns scoped resource counts for loaded blueprint", () => {
    const result = handleGetCanvasScopedResourceIds(blueprintWithShapes());
    expect(result.ok).toBe(true);
    const data = result.data?.[0] as { assetCount?: number; timeseriesCount?: number };
    expect(data?.assetCount).toBeGreaterThan(0);
    expect(data?.timeseriesCount).toBeGreaterThan(0);
  });

  it("rejects when blueprint is missing", () => {
    expect(handleGetCanvasScopedResourceIds(undefined).ok).toBe(false);
  });
});

describe("handleGetBlueprintContext", () => {
  it("serializes rule groups, bundles, and shape stats", () => {
    const result = handleGetBlueprintContext(
      blueprintWithShapes(),
      [{ shapeKey: "shape-a", output: [{ id: "g1", fill: "#ef4444" }], errors: [] }],
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      blueprintName: string;
      ruleGroups: Array<{ name: string }>;
      ruleBundles: Array<{ name: string }>;
      latestEvaluationShapeCount: number;
    };
    expect(payload.blueprintName).toBe("Handler Test BP");
    expect(payload.ruleGroups.map((g) => g.name)).toEqual(
      expect.arrayContaining(["Risk Group", "Zebra Group"])
    );
    expect(payload.ruleBundles[0].name).toBe("Main Bundle");
    expect(payload.latestEvaluationShapeCount).toBe(1);
  });
});

describe("handleGetRuleEvaluationSummary", () => {
  it("aggregates evaluation rows by fill and rule group", () => {
    const bp = blueprintWithShapes();
    const result = handleGetRuleEvaluationSummary(bp, [
      {
        shapeKey: "shape-a",
        output: [{ id: "g1", expression: "criticalRisk > 5", fill: "#ef4444" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const summary = JSON.parse(result.text ?? "{}") as {
      byFill: Record<string, { count: number }>;
      byRuleGroup: Record<string, { total: number }>;
    };
    expect(summary.byFill["#ef4444"]?.count).toBe(1);
    expect(summary.byRuleGroup["Risk Group"]?.total).toBe(1);
  });

  it("returns empty summary when no evaluation data", () => {
    const result = handleGetRuleEvaluationSummary(blueprintWithShapes(), undefined);
    expect(result.ok).toBe(true);
    expect(result.text).toContain("No evaluation data yet");
  });
});

describe("handleCreateRuleBundle", () => {
  it("builds preview for new bundle with member groups", () => {
    const result = handleCreateRuleBundle(
      { name: "Ops Bundle", ruleGroupNames: ["Risk Group"], bulkApply: true },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Ops Bundle");
    const spec = result.data?.[0] as { pendingAction?: { ruleGroupIds?: string[] } };
    expect(spec.pendingAction?.ruleGroupIds).toEqual(["g1"]);
  });

  it("rejects unknown member group names", () => {
    const result = handleCreateRuleBundle(
      { name: "Bad Bundle", ruleGroupNames: ["Missing Group"] },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("not found");
  });
});

describe("verbatimBindingCatalogLines", () => {
  it("returns deduplicated binding catalog lines", () => {
    const bp = blueprintWithShapes();
    const lines = verbatimBindingCatalogLines(bp);
    expect(lines.length).toBeGreaterThan(0);
    expect(lines[0]).toContain("criticalRisk");
  });

  it("filters bindings by view external id", () => {
    const bp = blueprintWithShapes();
    const lines = verbatimBindingCatalogLines(bp, "CogniteAsset");
    expect(lines.every((l) => l.includes("CogniteAsset"))).toBe(true);
    expect(verbatimBindingCatalogLines(bp, "MissingView")).toHaveLength(0);
  });

  it("returns empty array when blueprint has no rule groups", () => {
    expect(verbatimBindingCatalogLines(undefined)).toEqual([]);
  });
});

describe("handleAssignRuleGroup edge cases", () => {
  it("previews assignment to all asset shapes", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all_asset_shapes" },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Assign");
    const spec = result.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(1);
  });

  it("rejects invalid target", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "invalid" },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
  });

  it("rejects missing rule group name", () => {
    const result = handleAssignRuleGroup({ target: "all_asset_shapes" }, blueprintWithShapes());
    expect(result.ok).toBe(false);
  });
});

describe("handleToggleRuleGroup", () => {
  it("previews enable/disable with assignment count", () => {
    const result = handleToggleRuleGroup(
      { ruleGroupName: "Risk Group", enabled: false },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Disable");
    const spec = result.data?.[0] as { preview?: { shapesAssigned?: number } };
    expect(spec.preview?.shapesAssigned).toBe(1);
  });
});

describe("handleToggleRuleBundle", () => {
  it("previews bundle toggle with member count", () => {
    const result = handleToggleRuleBundle(
      { bundleName: "Main Bundle", enabled: false },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Disable");
    const spec = result.data?.[0] as { preview?: { memberCount?: number } };
    expect(spec.preview?.memberCount).toBe(1);
  });
});

describe("handleUnlinkRuleGroup", () => {
  it("previews unlink with shape count", () => {
    const result = handleUnlinkRuleGroup({ ruleGroupName: "Risk Group" }, blueprintWithShapes());
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Unlink");
  });
});

describe("handleUpdateRule", () => {
  it("previews rule patch by index", () => {
    const result = handleUpdateRule(
      {
        ruleGroupName: "Risk Group",
        ruleIndex: 0,
        expression: "criticalRisk > 10",
        fill: "#ff0000",
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      preview?: { proposed?: { expression?: string } };
    };
    expect(spec.preview?.proposed?.expression).toBe("criticalRisk > 10");
  });

  it("rejects out-of-range rule index", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 99 },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("out of range");
  });
});

describe("handleCreateRuleGroup validation", () => {
  it("rejects METADATA binding without subExtractor", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Meta rule",
        rules: [
          {
            expression: "status == true",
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
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("subExtractor");
  });

  it("warns on novel binding tuples", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Novel binding",
        rules: [
          {
            expression: "novelProp > 1",
            fill: "#ef4444",
            propertyBinding: {
              space: "cdf_cdm",
              view: "CogniteAsset",
              version: "v1",
              property: "novelProp",
              extractor: "CURRENT_VALUE",
            },
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    expect(result.text).toContain("Binding verification");
  });

  it("rejects relation rule missing link property", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Bad relation",
        rules: [
          {
            expression: "workOrders_count > 0",
            fill: "#ef4444",
            propertyBinding: {
              property: "workOrders",
              extractor: "METADATA",
              relationType: "reverse_direct",
            },
            relationView: TEST_WORK_ORDER_VIEW,
          },
        ],
      },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("relationLinkProperty");
  });
});

describe("handleGetCommentThreads", () => {
  it("returns threads from open comment map", () => {
    const comments = new Map([
      [
        "shape-a",
        [
          makeBlueprintComment({
            externalId: "c1",
            text: "Check valve",
            createdAt: "2026-01-01T00:00:00Z",
            resolved: false,
          }),
        ],
      ],
    ]);
    const result = handleGetCommentThreads(
      {},
      blueprintWithShapes(),
      () => comments,
      () => "Pump A"
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { threads: Array<{ resource: string }> };
    expect(payload.threads[0]?.resource).toBe("Pump A");
  });

  it("filters by asset name", () => {
    const comments = new Map([
      [
        "shape-a",
        [
          makeBlueprintComment({
            externalId: "c1",
            text: "Note",
            createdAt: "2026-01-01T00:00:00Z",
            resolved: false,
          }),
        ],
      ],
    ]);
    const result = handleGetCommentThreads(
      { assetName: "Pump" },
      blueprintWithShapes(),
      () => comments,
      () => "Pump A"
    );
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { threads: unknown[] };
    expect(payload.threads).toHaveLength(1);

    const noMatch = handleGetCommentThreads(
      { assetName: "Compressor" },
      blueprintWithShapes(),
      () => comments,
      () => "Pump A"
    );
    const empty = JSON.parse(noMatch.text ?? "{}") as { threads: unknown[] };
    expect(empty.threads).toHaveLength(0);
  });

  it("fails when comment context is unavailable", () => {
    expect(handleGetCommentThreads({}, blueprintWithShapes()).ok).toBe(false);
  });
});

describe("handleGetCanvasAssetGroups", () => {
  it("groups assets by name prefix with evaluation overlay", () => {
    const bp = blueprintWithShapes();
    const result = handleGetCanvasAssetGroups({ pattern: "pump", groupBy: "name_prefix" }, bp, [
      {
        shapeKey: "shape-a",
        output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as {
      groups: Array<{ assets: Array<{ name: string }> }>;
    };
    expect(payload.groups.some((g) => g.assets.some((a) => a.name === "Pump A"))).toBe(true);
  });
});

describe("buildBlueprintRichPreamble", () => {
  it("includes blueprint name and write-scoped catalog for asset intent", () => {
    const text = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      undefined,
      getAppSettingsFromNode(),
      "write",
      "asset"
    );
    expect(text).toContain("[Blueprint Context]");
    expect(text).toContain("Handler Test BP");
    expect(text).toContain("CRITICAL — DMS property identifiers");
    expect(text).toContain("criticalRisk");
  });

  it("includes evaluation summary for report intent", () => {
    const text = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      [{ shapeKey: "shape-a", output: [{ id: "g1", fill: "#ef4444" }], errors: [] }],
      getAppSettingsFromNode(),
      "report",
      "both"
    );
    expect(text).toContain("[End Context]");
  });

  it("includes timeseries write scope guidance", () => {
    const text = buildBlueprintRichPreamble(
      blueprintWithShapes(),
      undefined,
      getAppSettingsFromNode(),
      "write",
      "timeseries"
    );
    expect(text).toContain("Time Series");
    expect(text).toContain("latest_value");
    expect(text).toContain("CURRENT_VALUE");
  });

  it("default preamble includes terminology and blueprint externalId when set", () => {
    const bp = makeBlueprintDefinition({
      externalId: "bp-ext-1",
      name: "Handler Test BP",
      ruleGroups: blueprintWithShapes().ruleGroups,
      ornateShapes: blueprintWithShapes().ornateShapes,
    });
    const text = buildBlueprintRichPreamble(bp, undefined, getAppSettingsFromNode(), "default");
    expect(text).toContain('Blueprint externalId (CanvasShape.blueprint filter): "bp-ext-1"');
    expect(text).toContain("Terminology:");
    expect(text).toContain("WO = Work order linked to an asset");
  });

  it("truncates very long preamble output", () => {
    const hugeBp = makeBlueprintDefinition({
      name: "X".repeat(20_000),
      ruleGroups: Array.from({ length: 200 }, (_, i) =>
        makeRuleGroup({
          id: `g-${i}`,
          name: `Group ${i}`,
          rules: [
            makeRule({
              expression: "value > 1",
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: `prop${i}`,
                  extractor: "CURRENT_VALUE",
                },
              ],
            }),
          ],
        })
      ),
      ornateShapes: [assetShape("shape-a", "asset-1", "Pump A")],
    });
    const text = buildBlueprintRichPreamble(hugeBp, undefined, getAppSettingsFromNode(), "default");
    expect(text.length).toBeLessThanOrEqual(12_000);
    expect(text).toContain("…[truncated]");
  });
});

describe("handler null guards and optional args", () => {
  it("handleGetBlueprintContext rejects missing blueprint", () => {
    expect(handleGetBlueprintContext(undefined, undefined, getAppSettingsFromNode()).ok).toBe(
      false
    );
  });

  it("handleGetCanvasScopedResourceIds rejects missing blueprint", () => {
    expect(handleGetCanvasScopedResourceIds(undefined).ok).toBe(false);
  });

  it("handleGetCanvasScopedResourceIds uses live ornate export when provided", () => {
    const liveOrnate = [
      {
        className: "Rect",
        attrs: { id: "live-shape", coreAssetExternalId: "asset-live" },
        children: [],
      },
    ];
    const result = handleGetCanvasScopedResourceIds(blueprintWithShapes(), liveOrnate);
    expect(result.ok).toBe(true);
    const data = result.data?.[0] as { assetCount?: number };
    expect(data?.assetCount).toBe(1);
  });

  it("handleCreateRuleGroup rejects missing blueprint and empty name", () => {
    expect(
      handleCreateRuleGroup(
        { name: "X", rules: [{ expression: "true", fill: "#f00", propertyBinding: {} }] },
        undefined
      ).ok
    ).toBe(false);
    expect(
      handleCreateRuleGroup(
        { name: "", rules: [{ expression: "true", fill: "#f00" }] },
        blueprintWithShapes()
      ).ok
    ).toBe(false);
    expect(handleCreateRuleGroup({ name: "G", rules: [] }, blueprintWithShapes()).ok).toBe(false);
  });

  it("handleCreateRuleGroup accepts optional bundleName assignTarget and rule fields", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Full Group",
        bundleName: "Main Bundle",
        assignTarget: "all_asset_shapes",
        rules: [
          {
            name: "Named rule",
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            stroke: "#000000",
            text: "Alert",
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
    const spec = result.data?.[0] as {
      preview?: {
        bundleName?: string;
        assignTarget?: string;
        rows?: Array<{ stroke?: string; text?: string }>;
      };
    };
    expect(spec.preview?.bundleName).toBe("Main Bundle");
    expect(spec.preview?.assignTarget).toBe("all_asset_shapes");
    expect(spec.preview?.rows?.[0]?.stroke).toBe("#000000");
    expect(spec.preview?.rows?.[0]?.text).toBe("Alert");
  });

  it("handleCreateRuleGroup rejects unknown bundleName", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Orphan",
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

  it("handleCreateRuleBundle works with and without optional fields", () => {
    const minimal = handleCreateRuleBundle({ name: "Solo Bundle" }, blueprintWithShapes());
    expect(minimal.ok).toBe(true);
    const full = handleCreateRuleBundle(
      {
        name: "Full Bundle",
        description: "Desc",
        bulkApply: true,
        ruleGroupNames: ["Risk Group"],
      },
      blueprintWithShapes()
    );
    expect(full.ok).toBe(true);
    const spec = full.data?.[0] as { preview?: { description?: string; bulkApply?: boolean } };
    expect(spec.preview?.description).toBe("Desc");
    expect(spec.preview?.bulkApply).toBe(true);
  });

  it("handleCreateRuleBundle rejects missing blueprint and empty name", () => {
    expect(handleCreateRuleBundle({ name: "B" }, undefined).ok).toBe(false);
    expect(handleCreateRuleBundle({ name: "" }, blueprintWithShapes()).ok).toBe(false);
  });

  it("handleAssignRuleGroup covers all targets and null blueprint", () => {
    expect(
      handleAssignRuleGroup({ ruleGroupName: "Risk Group", target: "all" }, undefined).ok
    ).toBe(false);
    const tsOnly = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all_timeseries_shapes" },
      blueprintWithShapes()
    );
    expect(tsOnly.ok).toBe(true);
    const spec = tsOnly.data?.[0] as { preview?: { total?: number } };
    expect(spec.preview?.total).toBe(1);
  });

  it("handleToggleRuleGroup and handleToggleRuleBundle validate inputs", () => {
    expect(
      handleToggleRuleGroup({ ruleGroupName: "Risk Group", enabled: true }, undefined).ok
    ).toBe(false);
    expect(
      handleToggleRuleGroup({ ruleGroupName: "Missing", enabled: true }, blueprintWithShapes()).ok
    ).toBe(false);
    expect(handleToggleRuleBundle({ bundleName: "Main Bundle", enabled: true }, undefined).ok).toBe(
      false
    );
    expect(
      handleToggleRuleBundle({ bundleName: "Missing", enabled: true }, blueprintWithShapes()).ok
    ).toBe(false);
  });

  it("handleUnlinkRuleGroup validates blueprint and group name", () => {
    expect(handleUnlinkRuleGroup({ ruleGroupName: "Risk Group" }, undefined).ok).toBe(false);
    expect(handleUnlinkRuleGroup({ ruleGroupName: "Missing" }, blueprintWithShapes()).ok).toBe(
      false
    );
  });

  it("handleUpdateRule keeps current fill when optional fill absent", () => {
    const result = handleUpdateRule(
      { ruleGroupName: "Risk Group", ruleIndex: 0, expression: "criticalRisk > 99" },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      preview?: { proposed?: { expression?: string; fill?: string } };
    };
    expect(spec.preview?.proposed?.expression).toBe("criticalRisk > 99");
    expect(spec.preview?.proposed?.fill).toBe("#ef4444");
  });

  it("handleUpdateRule rejects invalid ruleIndex and missing blueprint", () => {
    expect(
      handleUpdateRule({ ruleGroupName: "Risk Group", ruleIndex: -1 }, blueprintWithShapes()).ok
    ).toBe(false);
    expect(handleUpdateRule({ ruleGroupName: "Risk Group", ruleIndex: 0 }, undefined).ok).toBe(
      false
    );
  });

  it("handleGetCanvasAssetGroups supports spatial grouping without pattern", () => {
    const result = handleGetCanvasAssetGroups({ groupBy: "spatial" }, blueprintWithShapes(), [
      {
        shapeKey: "shape-a",
        output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
        errors: [],
      },
    ]);
    expect(result.ok).toBe(true);
    const payload = JSON.parse(result.text ?? "{}") as { groups: unknown[] };
    expect(payload.groups.length).toBeGreaterThan(0);
  });

  it("handleGetCanvasAssetGroups rejects missing blueprint", () => {
    expect(handleGetCanvasAssetGroups({}, undefined, undefined).ok).toBe(false);
  });

  it("handleGetRuleEvaluationSummary aggregates by rule group for evaluated shapes", () => {
    const result = handleGetRuleEvaluationSummary(blueprintWithShapes(), [
      {
        shapeKey: "shape-a",
        output: [{ id: "g1", fill: "#ef4444", expression: "criticalRisk > 5" }],
        errors: ["eval failed"],
      },
    ]);
    expect(result.ok).toBe(true);
    const summary = JSON.parse(result.text ?? "{}") as {
      byRuleGroup?: Record<string, { total?: number }>;
    };
    expect(summary.byRuleGroup?.["Risk Group"]?.total).toBe(1);
  });

  it("verbatimBindingCatalogLines includes subExtractor and relation suffix", () => {
    const bp = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          rules: [
            makeRule({
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteAsset",
                  version: "v1",
                  property: "status",
                  extractor: "METADATA",
                  subExtractor: "active",
                },
              ],
            }),
          ],
        }),
      ],
    });
    const lines = verbatimBindingCatalogLines(bp);
    expect(lines.some((l) => l.includes("subExtractor=active"))).toBe(true);
  });

  it("handleCreateRuleGroup rejects invalid propertyBinding shape and whitespace property", () => {
    expect(
      handleCreateRuleGroup(
        { name: "Bad", rules: [{ expression: "true", fill: "#f00", propertyBinding: null }] },
        blueprintWithShapes()
      ).ok
    ).toBe(false);
    expect(
      handleCreateRuleGroup(
        {
          name: "Bad space",
          rules: [
            {
              expression: "true",
              fill: "#f00",
              propertyBinding: {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "bad prop",
                extractor: "CURRENT_VALUE",
              },
            },
          ],
        },
        blueprintWithShapes()
      ).ok
    ).toBe(false);
  });
});

describe("additional handler branch coverage", () => {
  it("blueprintCanvasShapeStats counts shapes without ids as skipped", () => {
    const bp = makeBlueprintDefinition({
      ornateShapes: [
        { className: "Rect", attrs: { x: 0, y: 0, id: "" }, children: [] },
        {
          className: "Rect",
          attrs: { id: "s1", coreAssetExternalId: "a1", coreTimeseriesExternalId: "ts-1" },
          children: [],
        },
      ],
    });
    const stats = blueprintCanvasShapeStats(bp);
    expect(stats.total).toBe(1);
    expect(stats.withAsset).toBe(1);
    expect(stats.withTimeseries).toBe(1);
  });

  it("formatRuleGroupCatalogLine lists sorted group names", () => {
    const line = formatRuleGroupCatalogLine([
      makeRuleGroup({ id: "g2", name: "Zebra", rules: [] }),
      makeRuleGroup({ id: "g1", name: "Alpha", rules: [] }),
    ]);
    expect(line).toContain('"Alpha"');
    expect(line.indexOf("Alpha")).toBeLessThan(line.indexOf("Zebra"));
  });

  it("handleToggleRuleBundle matches bundle name case-insensitively", () => {
    const result = handleToggleRuleBundle(
      { bundleName: "main bundle", enabled: true },
      blueprintWithShapes()
    );
    expect(result.ok).toBe(true);
  });

  it("handleGetCommentThreads returns threads sorted by newest root first", () => {
    const comments = () =>
      new Map([
        [
          "shape-a",
          [
            makeBlueprintComment({
              externalId: "old-root",
              text: "Older",
              createdAt: "2026-01-01T00:00:00Z",
              resolved: false,
            }),
            makeBlueprintComment({
              externalId: "new-root",
              text: "Newer",
              createdAt: "2026-01-03T00:00:00Z",
              resolved: false,
            }),
          ],
        ],
      ]);
    const result = handleGetCommentThreads({}, blueprintWithShapes(), comments, () => "Pump A");
    const payload = JSON.parse(result.text ?? "{}") as {
      threads: Array<{ rootCreatedAt: string; threadText: string }>;
    };
    expect(payload.threads[0]?.threadText).toContain("Newer");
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
              createdAt: "2026-01-05T00:00:00Z",
              resolved: true,
            }),
            makeBlueprintComment({
              externalId: "open-root",
              text: "Still open",
              createdAt: "2026-01-04T00:00:00Z",
              resolved: false,
            }),
          ],
        ],
      ]);
    const result = handleGetCommentThreads({}, blueprintWithShapes(), comments, () => "Pump A");
    const payload = JSON.parse(result.text ?? "{}") as { threads: Array<{ threadText: string }> };
    expect(payload.threads).toHaveLength(1);
    expect(payload.threads[0]?.threadText).toContain("Still open");
  });
});

describe("dispatchBlueprintClientTool handler routes", () => {
  const sdk = createMockCogniteClient();
  const bp = makeBlueprintDefinition({
    ruleGroups: [makeRuleGroup({ id: "g1", name: "Risk Group", enabled: true, rules: [] })],
    ruleBundles: [],
    ornateShapes: [
      {
        className: "Rect",
        attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetName: "Pump" },
        children: [],
      },
    ],
    shapeRuleGroups: { "shape-a": ["g1"] },
  });

  it("returns null for unknown tool names", async () => {
    const result = await dispatchBlueprintClientTool(
      "unknown_tool",
      {},
      {
        blueprint: bp,
        evaluation: [],
        appDmConfig: getAppSettingsFromNode(),
        sdk,
      }
    );
    expect(result).toBeNull();
  });

  it("routes get_blueprint_context and get_rule_evaluation_summary", async () => {
    const ctx = { blueprint: bp, evaluation: [], appDmConfig: getAppSettingsFromNode(), sdk };
    expect((await dispatchBlueprintClientTool("get_blueprint_context", {}, ctx))?.ok).toBe(true);
    expect((await dispatchBlueprintClientTool("get_rule_evaluation_summary", {}, ctx))?.ok).toBe(
      true
    );
  });

  it("routes toggle_rule_group and toggle_rule_bundle", async () => {
    const bundleBp = makeBlueprintDefinition({
      ruleGroups: [makeRuleGroup({ id: "g1", name: "Risk Group", enabled: true, rules: [] })],
      ruleBundles: [
        { id: "b1", name: "Bundle", enabled: true, bulkApply: true, ruleGroupIds: ["g1"] },
      ],
    });
    const ctx = {
      blueprint: bundleBp,
      evaluation: [],
      appDmConfig: getAppSettingsFromNode(),
      sdk,
    };
    expect(
      (
        await dispatchBlueprintClientTool(
          "toggle_rule_group",
          { ruleGroupName: "Risk Group", enabled: false },
          ctx
        )
      )?.ok
    ).toBe(true);
    expect(
      (
        await dispatchBlueprintClientTool(
          "toggle_rule_bundle",
          { bundleName: "Bundle", enabled: false },
          ctx
        )
      )?.ok
    ).toBe(true);
  });
});
