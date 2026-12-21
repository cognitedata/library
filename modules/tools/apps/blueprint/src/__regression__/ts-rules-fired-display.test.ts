import { describe, expect, it, vi } from "vitest";
import type { BlueprintDefinition, RuleGroup } from "../Blueprint/typings";

vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));

import { deriveShapeRuleGroups } from "../Blueprint/utils/rule-targeting";

const TS_BINDING = {
  space: "cdf_cdm",
  view: "CogniteTimeSeries",
  version: "v1",
  extractor: "CURRENT_VALUE",
  property: "latest_value",
};
const ASSET_BINDING = {
  space: "cdf_cdm",
  view: "CogniteAsset",
  version: "v1",
  extractor: "METADATA",
  property: "status",
};
const tsGroup = (id: string, tags: string[], extra: Record<string, unknown> = {}) =>
  ({ id, tags, rules: [{ propertyBinding: [TS_BINDING] }], ...extra }) as unknown as RuleGroup;
const assetGroup = (id: string, tags: string[]) =>
  ({ id, tags, rules: [{ propertyBinding: [ASSET_BINDING] }] }) as unknown as RuleGroup;

describe("deriveShapeRuleGroups — imported groups reach TS shapes through their tags", () => {
  const tsAttrs = { id: "ts-shape-1", coreTimeseriesExternalId: "ts-ext-abc" };
  const otherTsAttrs = { id: "ts-shape-2", coreTimeseriesExternalId: "ts-ext-other" };
  const assetAttrs = { id: "asset-shape-1", coreAssetExternalId: "asset-1" };
  const plainAttrs = { id: "plain-shape-1" };

  const derive = (
    shapes: Array<Record<string, unknown>>,
    ruleGroups: RuleGroup[],
    shapeRuleGroups: Record<string, string[]> = {}
  ) =>
    deriveShapeRuleGroups(
      {
        ornateShapes: shapes.map((attrs) => ({ attrs })) as BlueprintDefinition["ornateShapes"],
        shapeRuleGroups,
        ruleGroups,
        ruleBundles: [],
      },
      undefined
    );

  it("assigns a tagged group to a TS shape when the tag matches", () => {
    const result = derive([tsAttrs, assetAttrs], [tsGroup("rg-ts", ["ts-ext-abc"])]);
    expect(result["ts-shape-1"]).toEqual(["rg-ts"]);
    expect(result["asset-shape-1"]).toBeUndefined();
  });

  it("does NOT assign a tagged group to a TS shape when the tag does not match", () => {
    const result = derive([tsAttrs], [tsGroup("rg-ts", ["ts-ext-OTHER"])]);
    expect(result["ts-shape-1"]).toBeUndefined();
  });

  it("assigns an untagged time series group to every TS shape", () => {
    const result = derive([tsAttrs, otherTsAttrs, assetAttrs], [tsGroup("rg-ts-all", [])]);
    expect(result["ts-shape-1"]).toEqual(["rg-ts-all"]);
    expect(result["ts-shape-2"]).toEqual(["rg-ts-all"]);
    expect(result["asset-shape-1"]).toBeUndefined();
  });

  it("assigns an untagged asset group to asset shapes, never to TS shapes", () => {
    const result = derive([tsAttrs, assetAttrs], [assetGroup("rg-asset", [])]);
    expect(result["asset-shape-1"]).toEqual(["rg-asset"]);
    expect(result["ts-shape-1"]).toBeUndefined();
  });

  it("keeps an unlinked shape's stored assignments", () => {
    const result = derive([tsAttrs, plainAttrs], [assetGroup("rg-existing", [])], {
      "plain-shape-1": ["rg-existing"],
    });
    expect(result["plain-shape-1"]).toEqual(["rg-existing"]);
  });

  it("lists a group once on a TS shape that already had it", () => {
    const result = derive([tsAttrs], [tsGroup("rg-ts", ["ts-ext-abc"])], {
      "ts-shape-1": ["rg-ts", "rg-ts"],
    });
    expect(result["ts-shape-1"]).toEqual(["rg-ts"]);
  });
});
