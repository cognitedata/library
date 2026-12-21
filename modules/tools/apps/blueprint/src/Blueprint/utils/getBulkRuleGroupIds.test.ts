import type { BlueprintDefinition } from "@/Blueprint/typings";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { describe, expect, it } from "vitest";
import {
  collectDiagramAnnotationRectIdsForSkip,
  getBulkRuleGroupIds,
  getBundleBulkApplyRuleGroupIds,
  resolveAssignedRuleGroupIdsForEval,
} from "./getBulkRuleGroupIds";

const bp = (overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition =>
  makeBlueprintDefinition({
    ornateShapes: [],
    shapeRuleGroups: {},
    ruleGroups: [],
    ruleBundles: [],
    ...overrides,
  });

describe("getBulkRuleGroupIds", () => {
  it("skips plain diagram rects but keeps TS and asset linked rects", () => {
    const skip = collectDiagramAnnotationRectIdsForSkip([
      { attrs: { id: "plain", parentFileId: "file-1" } },
      { attrs: { id: "ts", parentFileId: "file-1", coreTimeseriesExternalId: "ts-1" } },
      { attrs: { id: "asset", parentFileId: "file-1", coreAssetExternalId: "a-1" } },
      { children: [{ attrs: { id: "child", parentFileId: "file-2" } }] },
    ]);
    expect(skip).toEqual(new Set(["plain", "child"]));
  });

  it("collects ordered unique group ids from FILE_URL parents and bulkApply bundles", () => {
    const def = bp({
      ornateShapes: [
        { className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] },
      ],
      shapeRuleGroups: { "file-1": ["g1", "g2", "missing"] },
      ruleGroups: [
        { id: "g1", name: "G1", enabled: true, rules: [] },
        { id: "g2", name: "G2", enabled: false, rules: [] },
      ],
      ruleBundles: [
        { id: "b1", name: "B1", enabled: true, bulkApply: true, ruleGroupIds: ["g1", "g2"] },
      ],
    });
    expect(getBulkRuleGroupIds(def)).toEqual(["g1", "g2"]);
    expect(getBundleBulkApplyRuleGroupIds(def)).toEqual(["g1"]);
    expect(
      resolveAssignedRuleGroupIdsForEval(["explicit"], ["bulk"], { isTimeseriesShape: false })
    ).toEqual(["explicit", "bulk"]);
    expect(
      resolveAssignedRuleGroupIdsForEval(["explicit"], ["bulk"], { isTimeseriesShape: true })
    ).toEqual(["explicit"]);
  });
});
