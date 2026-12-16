import { assignRuleGroupByTarget } from "@/Blueprint/utils/assignRuleGroupByTarget";
import { deriveShapeRuleGroups, setRuleGroupScope } from "@/Blueprint/utils/rule-targeting";
import type { OrnateExport } from "@/ornate";
import { makeRule, makeRuleGroup } from "@/test-utils";
import { describe, expect, it } from "vitest";

function ornateShapes(
  shapes: Array<{
    id: string;
    coreAssetExternalId?: string;
    coreTimeseriesExternalId?: string;
    coreFileExternalId?: string;
  }>
): OrnateExport {
  return shapes.map((s) => ({
    className: "Rect",
    attrs: {
      id: s.id,
      ...(s.coreAssetExternalId ? { coreAssetExternalId: s.coreAssetExternalId } : {}),
      ...(s.coreTimeseriesExternalId
        ? { coreTimeseriesExternalId: s.coreTimeseriesExternalId }
        : {}),
      ...(s.coreFileExternalId ? { coreFileExternalId: s.coreFileExternalId } : {}),
    },
    children: [],
  })) as OrnateExport;
}

describe("resource scope (replaces assignRuleGroupToResourceShapes)", () => {
  const assetRule = makeRule({
    propertyBinding: [
      {
        space: "cdf_cdm",
        view: "CogniteAsset",
        version: "v1",
        property: "name",
        extractor: "CURRENT_VALUE",
      },
    ],
  });

  it("a group scoped to one asset reaches every shape linked to that asset, and no other", () => {
    const group = setRuleGroupScope(makeRuleGroup({ id: "g1", rules: [assetRule] }), ["pump-01"]);
    const derived = deriveShapeRuleGroups(
      {
        ornateShapes: ornateShapes([
          { id: "s1", coreAssetExternalId: "pump-01" },
          { id: "s2", coreAssetExternalId: "pump-01" },
          { id: "s3", coreAssetExternalId: "pump-02" },
          { id: "s4" },
        ]),
        shapeRuleGroups: {},
        ruleGroups: [group],
        ruleBundles: [],
      },
      undefined
    );
    expect(derived).toEqual({ s1: ["g1"], s2: ["g1"] });
  });

  it("a stored assignment the scope does not cover is replaced on a linked shape", () => {
    const group = setRuleGroupScope(makeRuleGroup({ id: "g1", rules: [assetRule] }), ["pump-01"]);
    const derived = deriveShapeRuleGroups(
      {
        ornateShapes: ornateShapes([
          { id: "s1", coreAssetExternalId: "pump-01" },
          { id: "s3", coreAssetExternalId: "pump-02" },
        ]),
        shapeRuleGroups: { s1: ["g1", "g0"], s3: ["g1"] },
        ruleGroups: [group],
        ruleBundles: [],
      },
      undefined
    );
    expect(derived).toEqual({ s1: ["g1"] });
  });
});

describe("assignRuleGroupByTarget", () => {
  it("assigns to all, asset-only, or timeseries-only shapes", () => {
    const shapes = ornateShapes([
      { id: "asset-1", coreAssetExternalId: "a-1" },
      { id: "ts-1", coreTimeseriesExternalId: "ts-1" },
      { id: "plain-1" },
    ]);

    expect(assignRuleGroupByTarget({}, shapes, "g-all", "all")).toEqual({
      "asset-1": ["g-all"],
      "ts-1": ["g-all"],
      "plain-1": ["g-all"],
    });
    expect(assignRuleGroupByTarget({}, shapes, "g-asset", "all_asset_shapes")).toEqual({
      "asset-1": ["g-asset"],
    });
    expect(assignRuleGroupByTarget({}, shapes, "g-ts", "all_timeseries_shapes")).toEqual({
      "ts-1": ["g-ts"],
    });
  });

  it("does not duplicate an existing rule group assignment", () => {
    const shapes = ornateShapes([{ id: "asset-1", coreAssetExternalId: "a-1" }]);
    const result = assignRuleGroupByTarget({ "asset-1": ["g1"] }, shapes, "g1", "all");
    expect(result).toEqual({ "asset-1": ["g1"] });
  });

  it("skips export nodes without a shape id", () => {
    const shapes = ornateShapes([{ id: "" }, { id: "valid-1" }]);
    expect(assignRuleGroupByTarget({}, shapes, "g1", "all")).toEqual({ "valid-1": ["g1"] });
  });
});
