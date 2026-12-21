import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";
import {
  blueprintCanvasShapeStats,
  existingBindingTupleKeys,
  formatRuleGroupCatalogLine,
  handleGetBlueprintContext,
  handleQueryRuleGroupIntersection,
} from "./blueprintToolHandlers";
import * as ruleGroupEvaluation from "./ruleGroupEvaluation";

vi.mock("@/config/loadCustomerConfig", () => ({
  getCustomerVocabulary: () => ({
    abbreviations: [{ term: "WO", definition: "Work order linked to an asset" }],
    rankingHints: [],
    unitMap: [],
  }),
}));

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
      { id: "b1", name: "Main Bundle", enabled: true, bulkApply: true, ruleGroupIds: ["g1"] },
    ],
    shapeRuleGroups: { "shape-a": ["g1"] },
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

describe("blueprintToolHandlers", () => {
  it("formatRuleGroupCatalogLine sorts group names and handles empty list", () => {
    const line = formatRuleGroupCatalogLine([
      makeRuleGroup({ name: "Zebra" }),
      makeRuleGroup({ name: "Alpha" }),
    ]);
    expect(line.indexOf("Alpha")).toBeLessThan(line.indexOf("Zebra"));
    expect(formatRuleGroupCatalogLine([])).toContain("(none)");
  });

  it("blueprintCanvasShapeStats counts asset and timeseries shapes", () => {
    const stats = blueprintCanvasShapeStats(blueprintWithShapes());
    expect(stats.total).toBe(2);
    expect(stats.withAsset).toBe(1);
    expect(stats.withTimeseries).toBe(1);
    expect(blueprintCanvasShapeStats(undefined).total).toBe(0);
  });

  it("existingBindingTupleKeys collects unique binding tuples", () => {
    const keys = existingBindingTupleKeys(blueprintWithShapes());
    expect(keys.size).toBe(1);
    expect([...keys][0]).toContain("criticalRisk");
  });

  it("handleGetBlueprintContext returns ok", () => {
    const bp = blueprintWithShapes();
    expect(handleGetBlueprintContext(bp, undefined, getAppSettingsFromNode()).ok).toBe(true);
  });

  it("query_rule_group_intersection condition {propertyKey:'pressure', gt: 5} matches pressure > 5 and does not match shape whose length > 5", async () => {
    const bp = blueprintWithShapes();
    const spy = vi.spyOn(ruleGroupEvaluation, "evaluateOneRuleGroup").mockResolvedValue({
      ok: true,
      data: {
        groupName: "Risk Group",
        shapesAssigned: 2,
        shapesWithData: 2,
        ruleNames: ["High"],
        matches: [
          {
            name: "Pump A",
            externalId: "asset-a",
            matchedRule: "High",
            resolvedValues: { pressure: 10, length: 9 },
          },
          {
            name: "Pipe B",
            externalId: "asset-b",
            matchedRule: "High",
            resolvedValues: { length: 10 },
          },
        ],
      },
    } as never);

    try {
      const res = await handleQueryRuleGroupIntersection(
        {
          conditions: [
            {
              ruleGroupName: "Risk Group",
              resolvedValueFilter: { propertyKey: "pressure", gt: 5 },
            },
          ],
        },
        bp,
        createMockCogniteClient()
      );
      expect(res.ok).toBe(true);
      const parsed = JSON.parse(res.text) as { matchedShapes: Array<{ externalId: string }> };
      expect(parsed.matchedShapes.map((s) => s.externalId)).toEqual(["asset-a"]);
    } finally {
      spy.mockRestore();
    }
  });
});
