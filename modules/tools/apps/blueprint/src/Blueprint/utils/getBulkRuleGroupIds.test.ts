import type { BlueprintDefinition } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";

import {
  collectDiagramAnnotationRectIdsForSkip,
  collectRuleGroupIdsForExplodeMigration,
  getBulkRuleGroupIds,
  getBundleBulkApplyRuleGroupIds,
  inheritDiagramAnnotationShapeRuleGroups,
  resolveAnnotationInheritanceRuleIds,
  resolveAnnotationShapeRuleGroupsOnAdd,
  resolveAssetTaggedRuleGroupIds,
  resolveAssignedRuleGroupIdsForEval,
  tagRuleGroupForResourceScope,
} from "./getBulkRuleGroupIds";

type BlueprintTestFixture = Omit<Partial<BlueprintDefinition>, "ornateShapes"> & {
  ornateShapes?: unknown[];
};

function blueprint(overrides: BlueprintTestFixture = {}): BlueprintDefinition {
  return {
    ornateShapes: [],
    shapeRuleGroups: {},
    ruleGroups: [],
    ruleBundles: [],
    ...overrides,
  } as unknown as BlueprintDefinition;
}

describe("collectDiagramAnnotationRectIdsForSkip", () => {
  it("skips plain diagram rects but not TS or asset linked rects", () => {
    const skip = collectDiagramAnnotationRectIdsForSkip([
      { attrs: { id: "plain", parentFileId: "file-1" } },
      { attrs: { id: "ts", parentFileId: "file-1", coreTimeseriesExternalId: "ts-1" } },
      { attrs: { id: "asset", parentFileId: "file-1", coreAssetExternalId: "a-1" } },
      {
        attrs: {
          id: "nested",
          parentFileId: "file-1",
          parentAssetShapeId: "ts-parent",
        },
      },
      {
        children: [{ attrs: { id: "child", parentFileId: "file-2" } }],
      },
    ]);
    expect(skip).toEqual(new Set(["plain", "child"]));
  });
});

describe("getBulkRuleGroupIds", () => {
  it("returns empty array when no FILE_URL parents have assignments", () => {
    expect(getBulkRuleGroupIds(blueprint())).toEqual([]);
  });

  it("returns ordered unique group ids from FILE_URL parents", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-1", type: "FILE_URL" } },
        { attrs: { id: "file-2", type: "FILE_URL" } },
      ],
      shapeRuleGroups: {
        "file-1": ["g1", "g2"],
        "file-2": ["g2", "g3", "missing"],
      },
      ruleGroups: [
        { id: "g1", name: "G1", rules: [] },
        { id: "g2", name: "G2", rules: [] },
        { id: "g3", name: "G3", rules: [] },
      ],
    });
    expect(getBulkRuleGroupIds(bp)).toEqual(["g1", "g2", "g3"]);
  });
});

describe("resolveAssignedRuleGroupIdsForEval", () => {
  it("merges bulk ids for non-TS shapes only", () => {
    expect(
      resolveAssignedRuleGroupIdsForEval(["explicit"], ["bulk-1", "bulk-2"], {
        isTimeseriesShape: false,
      })
    ).toEqual(["explicit", "bulk-1", "bulk-2"]);
    expect(
      resolveAssignedRuleGroupIdsForEval(["explicit"], ["bulk-1"], { isTimeseriesShape: true })
    ).toEqual(["explicit"]);
  });
});

describe("getBundleBulkApplyRuleGroupIds", () => {
  it("respects bundle and group enabled flags unless ignored", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "g-on", name: "On", enabled: true, rules: [] },
        { id: "g-off", name: "Off", enabled: false, rules: [] },
      ],
      ruleBundles: [
        {
          id: "b-on",
          name: "Bundle",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["g-on", "g-off"],
        },
        {
          id: "b-off",
          name: "Off bundle",
          enabled: false,
          bulkApply: true,
          ruleGroupIds: ["g-on"],
        },
      ],
    });
    expect(getBundleBulkApplyRuleGroupIds(bp)).toEqual(["g-on"]);
    expect(
      getBundleBulkApplyRuleGroupIds(bp, { ignoreBundleEnabled: true, ignoreGroupEnabled: true })
    ).toEqual(["g-on", "g-off"]);
  });

  it("skips non-bulkApply bundles and unknown group ids", () => {
    const bp = blueprint({
      ruleGroups: [{ id: "g-on", name: "On", enabled: true, rules: [] }],
      ruleBundles: [
        { id: "b1", name: "No bulk", enabled: true, bulkApply: false, ruleGroupIds: ["g-on"] },
        { id: "b2", name: "Bulk", enabled: true, bulkApply: true, ruleGroupIds: ["missing"] },
      ],
    });
    expect(getBundleBulkApplyRuleGroupIds(bp)).toEqual([]);
  });
});

describe("inheritDiagramAnnotationShapeRuleGroups", () => {
  it("inherits generic groups onto diagram annotation rects without persisted edges", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-1", type: "FILE_URL" } },
        { attrs: { id: "annot-1", parentFileId: "file-1" } },
        { attrs: { id: "ts-annot", parentFileId: "file-1", coreTimeseriesExternalId: "ts-1" } },
      ],
      ruleGroups: [{ id: "rg-global", name: "Global", rules: [], tags: [] }],
      shapeRuleGroups: { "annot-existing": ["rg-other"] },
    });
    const next = inheritDiagramAnnotationShapeRuleGroups(bp);
    expect(next["annot-1"]).toEqual(["rg-global"]);
    expect(next["ts-annot"]).toBeUndefined();
  });

  it("does not overwrite shapes that already have persisted rule groups", () => {
    const bp = blueprint({
      ornateShapes: [{ attrs: { id: "annot-1", parentFileId: "file-1" } }],
      ruleGroups: [{ id: "rg-global", name: "Global", rules: [], tags: [] }],
      shapeRuleGroups: { "annot-1": ["rg-existing"] },
    });
    expect(inheritDiagramAnnotationShapeRuleGroups(bp)["annot-1"]).toEqual(["rg-existing"]);
  });
});

describe("resolveAnnotationInheritanceRuleIds", () => {
  it("resolveAnnotationInheritanceRuleIds includes no-tag groups and bulkApply bundle groups", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "rg-global", name: "Global", rules: [], tags: [] },
        { id: "rg-tagged", name: "Tagged", rules: [], tags: ["ts-1"] },
        { id: "rg-bulk", name: "Bulk", rules: [], tags: [] },
      ],
      ruleBundles: [
        { id: "b1", name: "Bulk", enabled: false, bulkApply: true, ruleGroupIds: ["rg-bulk"] },
      ],
    });
    expect(resolveAnnotationInheritanceRuleIds(bp, "file-1")).toEqual(["rg-global", "rg-bulk"]);
    expect(resolveAnnotationInheritanceRuleIds(bp, "")).toEqual(["rg-global", "rg-bulk"]);
  });
});

describe("resolveAssetTaggedRuleGroupIds", () => {
  it("returns groups tagged with the asset external id", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "rg-1", name: "A", rules: [], tags: ["asset-1"] },
        { id: "rg-2", name: "B", rules: [], tags: ["asset-2"] },
      ],
    });
    expect(resolveAssetTaggedRuleGroupIds(bp, "asset-1")).toEqual(["rg-1"]);
    expect(resolveAssetTaggedRuleGroupIds(bp, "  ")).toEqual([]);
  });
});

describe("resolveAnnotationShapeRuleGroupsOnAdd", () => {
  it("merges inherited and asset-tagged groups", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "rg-global", name: "Global", rules: [], tags: [] },
        { id: "rg-asset", name: "Asset", rules: [], tags: ["asset-1"] },
      ],
      ruleBundles: [],
    });
    expect(
      resolveAnnotationShapeRuleGroupsOnAdd(bp, "file-1", { coreAssetExternalId: "asset-1" })
    ).toEqual(["rg-global", "rg-asset"]);
  });
});

describe("tagRuleGroupForResourceScope", () => {
  it("returns group unchanged when no resource scope is provided", () => {
    const group = { id: "g1", name: "G", rules: [], tags: [] };
    expect(tagRuleGroupForResourceScope(group)).toBe(group);
  });

  it("returns group unchanged for file scope or empty external id", () => {
    const group = { id: "g1", name: "G", rules: [], tags: [] };
    expect(tagRuleGroupForResourceScope(group, { type: "file", externalId: "f-1" })).toBe(group);
    expect(tagRuleGroupForResourceScope(group, { type: "asset", externalId: "  " })).toBe(group);
  });

  it("tags asset and timeseries scopes", () => {
    const group = { id: "g1", name: "G", rules: [], tags: ["existing"] };
    expect(tagRuleGroupForResourceScope(group, { type: "asset", externalId: "asset-1" })).toEqual({
      ...group,
      tags: ["existing", "asset-1"],
    });
    expect(
      tagRuleGroupForResourceScope(
        { id: "g2", name: "G2", rules: [], tags: ["asset-1"] },
        { type: "asset", externalId: "asset-1" }
      ).tags
    ).toEqual(["asset-1"]);
  });
});

describe("collectRuleGroupIdsForExplodeMigration", () => {
  it("collects parent and child shape rule groups in order", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-old", type: "FILE_URL" } },
        { attrs: { id: "annot-1", parentFileId: "file-old" } },
      ],
      shapeRuleGroups: {
        "file-old": ["g-parent"],
        "annot-1": ["g-child", "g-parent"],
      },
    });
    expect(collectRuleGroupIdsForExplodeMigration(bp, "file-old")).toEqual(["g-parent", "g-child"]);
  });

  it("returns only parent groups when no annotation children exist", () => {
    const bp = blueprint({
      ornateShapes: [{ attrs: { id: "file-only", type: "FILE_URL" } }],
      shapeRuleGroups: { "file-only": ["g1", "g2"] },
      ruleGroups: [
        { id: "g1", name: "G1", rules: [] },
        { id: "g2", name: "G2", rules: [] },
      ],
    });
    expect(collectRuleGroupIdsForExplodeMigration(bp, "file-only")).toEqual(["g1", "g2"]);
  });
});

describe("inheritDiagramAnnotationShapeRuleGroups edge cases", () => {
  it("skips inheritance when annotation already has persisted rule groups", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-1", type: "FILE_URL" } },
        { attrs: { id: "annot-1", parentFileId: "file-1" } },
      ],
      shapeRuleGroups: {
        "file-1": ["g-global"],
        "annot-1": ["g-existing"],
      },
      ruleGroups: [
        { id: "g-global", name: "Global", rules: [], tags: [] },
        { id: "g-existing", name: "Existing", rules: [], tags: [] },
      ],
    });
    const next = inheritDiagramAnnotationShapeRuleGroups(bp);
    expect(next["annot-1"]).toEqual(["g-existing"]);
  });
});

describe("rule group helper edge cases", () => {
  it("resolveAnnotationShapeRuleGroupsOnAdd skips asset tags when external id blank", () => {
    const bp = blueprint({
      ruleGroups: [{ id: "rg-global", name: "Global", rules: [], tags: [] }],
    });
    expect(resolveAnnotationShapeRuleGroupsOnAdd(bp, "file-1", {})).toEqual(["rg-global"]);
  });

  it("tagRuleGroupForResourceScope tags timeseries scope", () => {
    const group = { id: "g1", name: "G", rules: [], tags: [] };
    expect(tagRuleGroupForResourceScope(group, { type: "timeseries", externalId: "ts-1" })).toEqual(
      { ...group, tags: ["ts-1"] }
    );
  });

  it("resolveAssignedRuleGroupIdsForEval deduplicates bulk ids", () => {
    expect(
      resolveAssignedRuleGroupIdsForEval(["g1", "g2"], ["g2", "g3"], { isTimeseriesShape: false })
    ).toEqual(["g1", "g2", "g3"]);
  });

  it("getBulkRuleGroupIds ignores non-FILE_URL shapes", () => {
    const bp = blueprint({
      ornateShapes: [{ attrs: { id: "asset-1", coreAssetExternalId: "a-1" } }],
      shapeRuleGroups: { "asset-1": ["g1"] },
      ruleGroups: [{ id: "g1", name: "G1", rules: [] }],
    });
    expect(getBulkRuleGroupIds(bp)).toEqual([]);
  });

  it("collectRuleGroupIdsForExplodeMigration returns empty when parent file id blank", () => {
    const bp = blueprint({
      ornateShapes: [{ attrs: { id: "file-1", type: "FILE_URL" } }],
      shapeRuleGroups: { "file-1": ["g1"] },
    });
    expect(collectRuleGroupIdsForExplodeMigration(bp, "")).toEqual([]);
  });

  it("resolveAnnotationInheritanceRuleIds skips tagged-only groups for inheritance", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "rg-global", name: "Global", rules: [], tags: [] },
        { id: "rg-tagged", name: "Tagged", rules: [], tags: ["ts-1"] },
      ],
    });
    expect(resolveAnnotationInheritanceRuleIds(bp, "file-1")).toEqual(["rg-global"]);
  });

  it("resolveAssignedRuleGroupIdsForEval preserves order when explicit ids duplicate bulk", () => {
    expect(
      resolveAssignedRuleGroupIdsForEval(["g1", "g2"], ["g2", "g3"], { isTimeseriesShape: false })
    ).toEqual(["g1", "g2", "g3"]);
  });

  it("tagRuleGroupForResourceScope does not duplicate existing asset tag", () => {
    const group = { id: "g1", name: "G", rules: [], tags: ["asset-1", "other"] };
    expect(
      tagRuleGroupForResourceScope(group, { type: "asset", externalId: "asset-1" }).tags
    ).toEqual(["asset-1", "other"]);
  });

  it("inheritDiagramAnnotationShapeRuleGroups inherits onto annotations not FILE_URL parents", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-1", type: "FILE_URL" } },
        { attrs: { id: "annot-1", parentFileId: "file-1" } },
      ],
      ruleGroups: [{ id: "rg-global", name: "Global", rules: [], tags: [] }],
      shapeRuleGroups: { "file-1": ["rg-global"] },
    });
    const next = inheritDiagramAnnotationShapeRuleGroups(bp);
    expect(next["annot-1"]).toEqual(["rg-global"]);
    expect(next["file-1"]).toEqual(["rg-global"]);
  });

  it("getBulkRuleGroupIds resolves FILE_URL id from top-level shape id", () => {
    const bp = blueprint({
      ornateShapes: [{ id: "file-top", attrs: { type: "FILE_URL" } }],
      shapeRuleGroups: { "file-top": ["g1", "g2"] },
      ruleGroups: [
        { id: "g1", name: "G1", rules: [] },
        { id: "g2", name: "G2", rules: [] },
      ],
    });
    expect(getBulkRuleGroupIds(bp)).toEqual(["g1", "g2"]);
  });

  it("collectDiagramAnnotationRectIdsForSkip ignores rects without ids or parentFileId", () => {
    const skip = collectDiagramAnnotationRectIdsForSkip([
      { attrs: { parentFileId: "file-1" } },
      { attrs: { id: "no-parent" } },
      { attrs: { id: "blank-parent", parentFileId: "" } },
    ]);
    expect(skip).toEqual(new Set());
  });

  it("inheritDiagramAnnotationShapeRuleGroups skips parentAssetShapeId annotations", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "annot-ts", parentFileId: "file-1", parentAssetShapeId: "ts-parent" } },
      ],
      ruleGroups: [{ id: "rg-global", name: "Global", rules: [], tags: [] }],
    });
    expect(inheritDiagramAnnotationShapeRuleGroups(bp)["annot-ts"]).toBeUndefined();
  });

  it("getBundleBulkApplyRuleGroupIds can ignore only bundle enabled state", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "g-on", name: "On", enabled: true, rules: [] },
        { id: "g-off", name: "Off", enabled: false, rules: [] },
      ],
      ruleBundles: [
        {
          id: "b-off",
          name: "Disabled bundle",
          enabled: false,
          bulkApply: true,
          ruleGroupIds: ["g-on", "g-off"],
        },
      ],
    });
    expect(getBundleBulkApplyRuleGroupIds(bp, { ignoreBundleEnabled: true })).toEqual(["g-on"]);
    expect(
      getBundleBulkApplyRuleGroupIds(bp, { ignoreBundleEnabled: true, ignoreGroupEnabled: true })
    ).toEqual(["g-on", "g-off"]);
  });

  it("collectRuleGroupIdsForExplodeMigration ignores children with different parentFileId", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-old", type: "FILE_URL" } },
        { attrs: { id: "annot-other", parentFileId: "file-other" } },
      ],
      shapeRuleGroups: {
        "file-old": ["g-parent"],
        "annot-other": ["g-other"],
      },
    });
    expect(collectRuleGroupIdsForExplodeMigration(bp, "file-old")).toEqual(["g-parent"]);
  });

  it("inheritDiagramAnnotationShapeRuleGroups leaves annotations without inherited groups unchanged", () => {
    const bp = blueprint({
      ornateShapes: [{ attrs: { id: "annot-1", parentFileId: "file-1" } }],
      ruleGroups: [{ id: "rg-tagged", name: "Tagged", rules: [], tags: ["ts-1"] }],
    });
    const next = inheritDiagramAnnotationShapeRuleGroups(bp);
    expect(next["annot-1"]).toBeUndefined();
  });

  it("resolveAnnotationInheritanceRuleIds dedupes bulkApply groups already in ruleGroups", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "rg-shared", name: "Shared", rules: [], tags: [] },
        { id: "rg-extra", name: "Extra", rules: [], tags: [] },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "Bulk",
          enabled: true,
          bulkApply: true,
          ruleGroupIds: ["rg-shared", "rg-extra"],
        },
      ],
    });
    expect(resolveAnnotationInheritanceRuleIds(bp, "file-1")).toEqual(["rg-shared", "rg-extra"]);
  });

  it("collectDiagramAnnotationRectIdsForSkip walks nested children", () => {
    const skip = collectDiagramAnnotationRectIdsForSkip([
      {
        children: [
          { attrs: { id: "deep", parentFileId: "file-1" } },
          { children: [{ attrs: { id: "deeper", parentFileId: "file-2" } }] },
        ],
      },
    ]);
    expect(skip).toEqual(new Set(["deep", "deeper"]));
  });

  it("resolveAssignedRuleGroupIdsForEval returns explicit only for timeseries shapes", () => {
    expect(
      resolveAssignedRuleGroupIdsForEval(["g1"], ["bulk"], { isTimeseriesShape: true })
    ).toEqual(["g1"]);
  });

  it("getBundleBulkApplyRuleGroupIds skips disabled bundles by default", () => {
    const bp = blueprint({
      ruleGroups: [{ id: "g1", name: "G1", enabled: true, rules: [] }],
      ruleBundles: [
        { id: "b-off", name: "Off", enabled: false, bulkApply: true, ruleGroupIds: ["g1"] },
      ],
    });
    expect(getBundleBulkApplyRuleGroupIds(bp)).toEqual([]);
  });

  it("getBundleBulkApplyRuleGroupIds treats undefined bulkApply as enabled", () => {
    const bp = blueprint({
      ruleGroups: [{ id: "g1", name: "G1", enabled: true, rules: [] }],
      ruleBundles: [{ id: "b1", name: "Default bulk", enabled: true, ruleGroupIds: ["g1"] }],
    });
    expect(getBundleBulkApplyRuleGroupIds(bp)).toEqual(["g1"]);
  });

  it("collectRuleGroupIdsForExplodeMigration dedupes repeated group ids", () => {
    const bp = blueprint({
      ornateShapes: [
        { attrs: { id: "file-old", type: "FILE_URL" } },
        { attrs: { id: "annot-1", parentFileId: "file-old" } },
      ],
      shapeRuleGroups: {
        "file-old": ["g1"],
        "annot-1": ["g1", "g2"],
      },
    });
    expect(collectRuleGroupIdsForExplodeMigration(bp, "file-old")).toEqual(["g1", "g2"]);
  });

  it("inheritDiagramAnnotationShapeRuleGroups skips shapes without ids", () => {
    const bp = blueprint({
      ornateShapes: [{ attrs: { parentFileId: "file-1" } }],
      ruleGroups: [{ id: "rg-global", name: "Global", rules: [], tags: [] }],
    });
    const next = inheritDiagramAnnotationShapeRuleGroups(bp);
    expect(Object.keys(next)).toHaveLength(0);
  });

  it("resolveAnnotationShapeRuleGroupsOnAdd avoids duplicate asset tags", () => {
    const bp = blueprint({
      ruleGroups: [
        { id: "rg-global", name: "Global", rules: [], tags: [] },
        { id: "rg-asset", name: "Asset", rules: [], tags: ["asset-1"] },
      ],
    });
    expect(
      resolveAnnotationShapeRuleGroupsOnAdd(bp, "file-1", { coreAssetExternalId: "asset-1" })
    ).toEqual(["rg-global", "rg-asset"]);
  });
});
