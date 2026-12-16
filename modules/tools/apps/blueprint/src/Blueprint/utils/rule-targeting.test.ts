import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  addToRuleGroupScope,
  applyRuleScope,
  buildRuleTargeting,
  deriveShapeRuleGroups,
  removeFromRuleGroupScope,
  repairRuleGroupTags,
  ruleGroupScope,
  ruleGroupsForShape,
  ruleKinds,
  setRuleGroupScope,
  shapeLinkFromAttrs,
} from "./rule-targeting";

const ASSET_VIEW = { space: "sp", view: "Pump", version: "v1" };
const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
/** `Pump` would read as an asset by name too; the map makes the test independent of that. */
const kinds = new Map([
  ["sp:Pump/v1", "asset" as const],
  ["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const],
]);

const binding = (view: typeof ASSET_VIEW, property: string, extra: Partial<PropertyBinding> = {}) =>
  ({ ...view, property, extractor: "CURRENT_VALUE", ...extra }) as PropertyBinding;

const group = (id: string, views: Array<typeof ASSET_VIEW>, tags: string[] = []): RuleGroup =>
  ({
    id,
    name: id,
    tags,
    rules: [
      {
        id: `${id}-rule`,
        type: "single",
        expression: "x > 1",
        output: { fill: "red" },
        propertyBinding: views.map((view) =>
          binding(view, view === TS_VIEW ? "latest_value" : "x")
        ),
      },
    ],
  }) as unknown as RuleGroup;

const chip = (id: string, series: string) => ({
  attrs: { id, coreTimeseriesExternalId: series },
});
const assetDrawing = (id: string, asset: string) => ({
  attrs: { id, type: "RECT", manualLink: "asset", coreAssetExternalId: asset },
});
const annotationBox = (id: string, asset: string) => ({
  attrs: { id, type: "RECT", parentFileId: "sheet-1", coreAssetExternalId: asset },
});
const sheet = { attrs: { id: "sheet-1", type: "FILE_URL", fileReference: { externalId: "f" } } };
const unlinked = { attrs: { id: "free-rect", type: "RECT" } };

const blueprint = (
  ruleGroups: RuleGroup[],
  ornateShapes: unknown[],
  shapeRuleGroups: Record<string, string[]> = {},
  ruleBundles: unknown[] = []
) => ({ ruleGroups, ornateShapes, shapeRuleGroups, ruleBundles }) as unknown as BlueprintDefinition;

describe("shapeLinkFromAttrs", () => {
  it("a series wins over an asset, an asset over a file; a sheet is no link", () => {
    expect(
      shapeLinkFromAttrs({ coreTimeseriesExternalId: "ts", coreAssetExternalId: "a" })
    ).toEqual({ kind: "timeseries", externalId: "ts" });
    expect(shapeLinkFromAttrs({ coreAssetExternalId: " a " })).toEqual({
      kind: "asset",
      externalId: "a",
    });
    expect(shapeLinkFromAttrs({ coreFileExternalId: "f" })).toEqual({
      kind: "file",
      externalId: "f",
    });
    expect(shapeLinkFromAttrs(sheet.attrs)).toBeUndefined();
  });
});

describe("ruleKinds", () => {
  it("a rule runs on the kind every scalar binding reads", () => {
    expect([...ruleKinds({ propertyBinding: [binding(TS_VIEW, "latest_value")] }, kinds)]).toEqual([
      "timeseries",
    ]);
    expect([...ruleKinds({ propertyBinding: [binding(ASSET_VIEW, "x")] }, kinds)]).toEqual([
      "asset",
    ]);
  });

  it("a mixed rule runs on neither; a relation-only rule runs on assets", () => {
    expect(
      ruleKinds(
        { propertyBinding: [binding(ASSET_VIEW, "x"), binding(TS_VIEW, "latest_value")] },
        kinds
      ).size
    ).toBe(0);
    expect([
      ...ruleKinds(
        { propertyBinding: [binding(ASSET_VIEW, "acts", { relationType: "reverse_direct" })] },
        kinds
      ),
    ]).toEqual(["asset"]);
  });
});

describe("scope helpers", () => {
  it("setRuleGroupScope sorts and de-duplicates; an empty list means all", () => {
    expect(setRuleGroupScope({ tags: [] }, ["b", " a", "b", ""]).tags).toEqual(["a", "b"]);
    expect(setRuleGroupScope({ tags: ["a"] }, []).tags).toEqual([]);
    expect(ruleGroupScope(setRuleGroupScope({ tags: ["a"] }, "all"))).toBe("all");
  });

  it("adding to an all-scope group keeps it all; removing the last resource is refused", () => {
    expect(addToRuleGroupScope({ tags: [] }, ["a"]).tags).toEqual([]);
    expect(addToRuleGroupScope({ tags: ["b"] }, ["a"]).tags).toEqual(["a", "b"]);
    expect(removeFromRuleGroupScope({ tags: ["a", "b"] }, "a")?.tags).toEqual(["b"]);
    expect(removeFromRuleGroupScope({ tags: ["a"] }, "a")).toBeUndefined();
    expect(removeFromRuleGroupScope({ tags: [] }, "a")).toBeUndefined();
  });
});

describe("ruleGroupsForShape", () => {
  const tsAll = group("ts-all", [TS_VIEW]);
  const tsOne = group("ts-one", [TS_VIEW], ["TS-1"]);
  const assetAll = group("asset-all", [ASSET_VIEW]);
  const targeting = buildRuleTargeting(blueprint([tsAll, tsOne, assetAll], []), kinds);

  it("an untagged group applies to every shape of its kind; a tagged one only to its resources", () => {
    expect(ruleGroupsForShape(targeting, { kind: "timeseries", externalId: "TS-1" }, [])).toEqual([
      "ts-all",
      "ts-one",
    ]);
    expect(ruleGroupsForShape(targeting, { kind: "timeseries", externalId: "TS-2" }, [])).toEqual([
      "ts-all",
    ]);
    // An asset rule never applies to a chip, and a time series rule never to an asset.
    expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "TS-1" }, [])).toEqual([
      "asset-all",
    ]);
  });

  it("stored assignments only decide for unlinked shapes, and only for groups that exist", () => {
    expect(ruleGroupsForShape(targeting, undefined, ["ts-one", "gone", "ts-one"])).toEqual([
      "ts-one",
    ]);
    expect(
      ruleGroupsForShape(targeting, { kind: "timeseries", externalId: "TS-2" }, ["ts-one"])
    ).toEqual(["ts-all"]);
  });

  it("a group in a bulk-apply bundle applies everywhere, whatever its tags", () => {
    const bp = blueprint([tsOne], [], {}, [
      { id: "b", name: "b", bulkApply: true, ruleGroupIds: ["ts-one"] },
    ]);
    expect(
      ruleGroupsForShape(buildRuleTargeting(bp, kinds), { kind: "timeseries", externalId: "X" }, [])
    ).toEqual(["ts-one"]);
  });
});

describe("deriveShapeRuleGroups", () => {
  const tsAll = group("ts-all", [TS_VIEW]);
  const assetOne = group("asset-one", [ASSET_VIEW], ["P-1"]);

  it("replaces linked shapes' entries, keeps unlinked ones, leaves annotation boxes alone", () => {
    const bp = blueprint(
      [tsAll, assetOne],
      [sheet, chip("c1", "TS-1"), assetDrawing("d1", "P-1"), annotationBox("box", "P-1"), unlinked],
      { c1: [], d1: ["ts-all"], box: ["stale"], "free-rect": ["asset-one"], "sheet-1": ["ts-all"] }
    );
    expect(deriveShapeRuleGroups(bp, kinds)).toEqual({
      c1: ["ts-all"],
      d1: ["asset-one"],
      box: ["stale"],
      "free-rect": ["asset-one"],
      "sheet-1": ["ts-all"],
    });
  });

  it("returns the stored object itself when nothing changed, and drops emptied entries", () => {
    const stored = { c1: ["ts-all"] };
    expect(deriveShapeRuleGroups(blueprint([tsAll], [chip("c1", "TS-1")], stored), kinds)).toBe(
      stored
    );
    expect(
      deriveShapeRuleGroups(blueprint([assetOne], [chip("c1", "TS-1")], { c1: ["x"] }), kinds)
    ).toEqual({});
  });
});

describe("repairRuleGroupTags", () => {
  it("tags an untagged group stored only on shapes of one resource", () => {
    const g = group("g", [ASSET_VIEW]);
    const bp = blueprint(
      [g],
      [assetDrawing("d1", "P-1"), assetDrawing("d2", "P-1"), assetDrawing("d3", "P-2")],
      { d1: ["g"], d2: ["g"] }
    );
    expect(repairRuleGroupTags(bp, kinds)).toEqual(new Map([["g", ["P-1"]]]));
  });

  it("leaves an 'all' group alone: its assignments include the sheet or unlinked shapes", () => {
    const g = group("g", [TS_VIEW]);
    const bp = blueprint([g], [sheet, chip("c1", "TS-1"), chip("c2", "TS-2")], {
      "sheet-1": ["g"],
      c1: ["g"],
      c2: ["g"],
    });
    expect(repairRuleGroupTags(bp, kinds).size).toBe(0);
  });

  it("leaves tagged groups, bulk-apply groups and asset groups over several assets alone", () => {
    const tagged = group("tagged", [ASSET_VIEW], ["P-1"]);
    const bulk = group("bulk", [ASSET_VIEW]);
    const spread = group("spread", [ASSET_VIEW]);
    const bp = blueprint(
      [tagged, bulk, spread],
      [assetDrawing("d1", "P-1"), assetDrawing("d2", "P-2")],
      { d1: ["tagged", "bulk", "spread"], d2: ["spread"] },
      [{ id: "b", name: "b", bulkApply: true, ruleGroupIds: ["bulk"] }]
    );
    expect(repairRuleGroupTags(bp, kinds).size).toBe(0);
  });

  it("applyRuleScope returns the same groups when nothing is repaired", () => {
    const groups = [group("g", [TS_VIEW], ["TS-1"])];
    const result = applyRuleScope(blueprint(groups, [chip("c1", "TS-1")]), kinds);
    expect(result.ruleGroups).toBe(groups);
    expect(result.repaired).toEqual([]);
    expect(result.shapeRuleGroups).toEqual({ c1: ["g"] });
  });
});
