import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  inferRuleGroupAssignmentScope,
  resolveRuleGroupDisplayTags,
} from "@/Blueprint/utils/rule-group-scope";
import { describe, expect, it } from "vitest";

function bp(partial: Partial<BlueprintDefinition>): BlueprintDefinition {
  return partial as BlueprintDefinition;
}

describe("inferRuleGroupAssignmentScope", () => {
  it("returns this_shape when the group is assigned to exactly one shape", () => {
    const scope = inferRuleGroupAssignmentScope(
      bp({
        ornateShapes: [
          { className: "Rect", attrs: { id: "s1" }, children: [] },
          { className: "Rect", attrs: { id: "s2" }, children: [] },
        ],
        shapeRuleGroups: { s1: ["g1"] },
        ruleGroups: [{ id: "g1", name: "G1", rules: [] }],
      }),
      "g1"
    );
    expect(scope).toBe("this_shape");
  });

  it("returns all_shapes when the group is assigned to every canvas shape", () => {
    const scope = inferRuleGroupAssignmentScope(
      bp({
        ornateShapes: [
          { className: "Rect", attrs: { id: "s1" }, children: [] },
          { className: "Rect", attrs: { id: "s2" }, children: [] },
        ],
        shapeRuleGroups: { s1: ["g1"], s2: ["g1"] },
        ruleGroups: [{ id: "g1", name: "G1", rules: [] }],
      }),
      "g1"
    );
    expect(scope).toBe("all_shapes");
  });

  it("returns all_shapes when the group is in a bulk-apply bundle", () => {
    const scope = inferRuleGroupAssignmentScope(
      bp({
        ornateShapes: [],
        shapeRuleGroups: {},
        ruleGroups: [{ id: "g1", name: "G1", rules: [], enabled: true }],
        ruleBundles: [
          {
            id: "b1",
            name: "Bundle",
            ruleGroupIds: ["g1"],
            enabled: true,
            bulkApply: true,
          },
        ],
      }),
      "g1"
    );
    expect(scope).toBe("all_shapes");
  });
});

describe("resolveRuleGroupDisplayTags", () => {
  it("returns persisted group tags when present", () => {
    const tags = resolveRuleGroupDisplayTags(
      bp({ ornateShapes: [], shapeRuleGroups: {}, ruleGroups: [] }),
      { id: "g1", tags: ["asset-pump-01"] }
    );
    expect(tags).toEqual(["asset-pump-01"]);
  });

  it("derives asset externalId from a single assigned shape when tags are missing", () => {
    const tags = resolveRuleGroupDisplayTags(
      bp({
        ornateShapes: [
          {
            className: "Rect",
            attrs: { id: "s1", coreAssetExternalId: "Asset Information-NE03-LOC-85741" },
            children: [],
          },
        ],
        shapeRuleGroups: { s1: ["g1"] },
        ruleGroups: [{ id: "g1", name: "G1", rules: [] }],
      }),
      { id: "g1", tags: [] }
    );
    expect(tags).toEqual(["Asset Information-NE03-LOC-85741"]);
  });

  it("derives a single shared resource id across multiple assigned shapes", () => {
    const tags = resolveRuleGroupDisplayTags(
      bp({
        ornateShapes: [
          {
            className: "Rect",
            attrs: { id: "r1", coreAssetExternalId: "asset-pump-01" },
            children: [],
          },
          {
            className: "Rect",
            attrs: { id: "r2", coreAssetExternalId: "asset-pump-01" },
            children: [],
          },
        ],
        shapeRuleGroups: { r1: ["g1"], r2: ["g1"] },
        ruleGroups: [{ id: "g1", name: "G1", rules: [] }],
      }),
      { id: "g1" }
    );
    expect(tags).toEqual(["asset-pump-01"]);
  });

  it("returns empty when assigned shapes have no linked resource external id", () => {
    const tags = resolveRuleGroupDisplayTags(
      bp({
        ornateShapes: [{ className: "Rect", attrs: { id: "s1" }, children: [] }],
        shapeRuleGroups: { s1: ["g1"] },
        ruleGroups: [{ id: "g1", name: "G1", rules: [] }],
      }),
      { id: "g1" }
    );
    expect(tags).toEqual([]);
  });
});
