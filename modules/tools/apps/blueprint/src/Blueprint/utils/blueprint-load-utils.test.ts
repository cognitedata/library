import type { BlueprintDefinition } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  applyDefaultEnableToBlueprint,
  isIncompleteRuleGraphSave,
  isIncompleteShapeSave,
  maxFlatShapeBaseline,
  mergeLiveRuleToggleSource,
  mergePendingRuleGraphOntoBlueprint,
  pendingRuleGraphMatchesBlueprint,
} from "./blueprint-load-utils";

describe("blueprint-load-utils", () => {
  const baseBlueprint = {
    externalId: "bp-1",
    ruleGroups: [
      {
        id: "g1",
        name: "Group",
        enabled: true,
        rules: [{ id: "r1", enabled: true, expression: "true" }],
      },
    ],
    ruleBundles: [{ id: "b1", name: "Bundle", enabled: true, ruleGroupIds: ["g1"] }],
    shapeRuleGroups: { "shape-1": ["g1"] },
    ornateShapes: [{ attrs: { id: "shape-1" } }],
  } as unknown as BlueprintDefinition;

  it("disables all toggles on first load and preserves live toggles on refetch", () => {
    const first = applyDefaultEnableToBlueprint(baseBlueprint, baseBlueprint, true);
    expect(first.ruleGroups?.[0]?.enabled).toBe(false);
    expect(first.ruleBundles?.[0]?.enabled).toBe(false);

    const refetched = applyDefaultEnableToBlueprint(baseBlueprint, baseBlueprint, false);
    expect(refetched.ruleGroups?.[0]?.enabled).toBe(true);
    expect(refetched.ruleBundles?.[0]?.enabled).toBe(true);
  });

  it("detects incomplete shape and rule graph saves", () => {
    expect(isIncompleteShapeSave(40, 100)).toBe(true);
    expect(isIncompleteShapeSave(100, 100)).toBe(false);
    expect(maxFlatShapeBaseline(40, 120, undefined)).toBe(120);

    const emptyRules = {
      ...baseBlueprint,
      ruleGroups: [{ id: "g1", name: "G", rules: [] }],
    } as unknown as BlueprintDefinition;
    expect(isIncompleteRuleGraphSave(emptyRules)).toBe(true);
    expect(isIncompleteRuleGraphSave(emptyRules, baseBlueprint)).toBe(true);
    expect(
      isIncompleteRuleGraphSave({ ...baseBlueprint, ruleGroups: [], shapeRuleGroups: {} })
    ).toBe(false);
  });

  it("merges a pending rule graph onto the blueprint", () => {
    const pending = {
      externalId: "bp-1",
      ruleGroups: [{ id: "g2", name: "New", rules: [] }],
      ruleBundles: [],
      shapeRuleGroups: { "shape-2": ["g2"] },
    } as unknown as BlueprintDefinition;
    expect(pendingRuleGraphMatchesBlueprint(pending, baseBlueprint, "bp-1")).toBe(true);
    const merged = mergePendingRuleGraphOntoBlueprint(baseBlueprint, pending, "bp-1");
    expect(merged.ruleGroups?.map((g) => g.id)).toEqual(["g1", "g2"]);
    expect(merged.shapeRuleGroups).toEqual(baseBlueprint.shapeRuleGroups);
    expect(mergePendingRuleGraphOntoBlueprint(baseBlueprint, null)).toBe(baseBlueprint);
  });

  describe("mergeLiveRuleToggleSource", () => {
    const group = (id: string, enabled: boolean, ruleIds: string[] = []) => ({
      id,
      name: id,
      enabled,
      rules: ruleIds.map((rid) => ({ id: rid, enabled })),
    });
    const bp = (
      ruleGroups: ReturnType<typeof group>[],
      ruleBundles: BlueprintDefinition["ruleBundles"] = []
    ) => ({ externalId: "bp-1", ruleGroups, ruleBundles }) as unknown as BlueprintDefinition;

    it("keeps Recoil flags and adds groups, rules, and bundles only a snapshot holds", () => {
      const recoil = bp([group("g1", false, ["r1"])]);
      expect(mergeLiveRuleToggleSource(recoil, bp([group("g1", true, ["r1"])]))).toBe(recoil);

      const snapshot = bp(
        [group("g1", true, ["r1", "r2"]), group("g-new", true, ["r-new"])],
        [{ id: "b-new", name: "New", ruleGroupIds: ["g-new"], enabled: true }]
      );
      const merged = mergeLiveRuleToggleSource(recoil, snapshot);
      expect(merged?.ruleGroups?.map((g) => [g.id, g.enabled])).toEqual([
        ["g1", false],
        ["g-new", true],
      ]);
      expect(merged?.ruleGroups?.[0]?.rules?.map((r) => [r.id, r.enabled])).toEqual([
        ["r1", false],
        ["r2", true],
      ]);
      expect(merged?.ruleBundles?.map((b) => b.id)).toEqual(["b-new"]);
    });
  });
});
