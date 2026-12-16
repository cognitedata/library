import type { BlueprintDefinition } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";

import {
  applyDefaultEnableToBlueprint,
  countBlueprintRules,
  countFlatOrnateShapes,
  isIncompleteRuleGraphSave,
  isIncompleteShapeSave,
  maxFlatShapeBaseline,
  mergeLiveRuleToggleSource,
  mergePendingRuleGraphOntoBlueprint,
  pendingRuleGraphMatchesBlueprint,
  shapeHasRuleGroupAssignments,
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

  it("counts flat ornate shapes and blueprint rules", () => {
    expect(countFlatOrnateShapes(baseBlueprint.ornateShapes)).toBe(1);
    expect(countBlueprintRules(baseBlueprint)).toBe(1);
    expect(shapeHasRuleGroupAssignments(baseBlueprint)).toBe(true);
  });

  it("applyDefaultEnableToBlueprint disables all on first load", () => {
    const next = applyDefaultEnableToBlueprint(baseBlueprint, baseBlueprint, true);
    expect(next.ruleGroups?.[0]?.enabled).toBe(false);
    expect(next.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(false);
    expect(next.ruleBundles?.[0]?.enabled).toBe(false);
  });

  it("applyDefaultEnableToBlueprint preserves live toggles on refetch", () => {
    const live = {
      ...baseBlueprint,
      ruleGroups: [
        { ...baseBlueprint.ruleGroups![0]!, enabled: true, rules: [{ id: "r1", enabled: true }] },
      ],
      ruleBundles: [{ ...baseBlueprint.ruleBundles![0]!, enabled: true }],
    } as unknown as BlueprintDefinition;
    const next = applyDefaultEnableToBlueprint(baseBlueprint, live, false);
    expect(next.ruleGroups?.[0]?.enabled).toBe(true);
    expect(next.ruleBundles?.[0]?.enabled).toBe(true);
  });

  it("applyDefaultEnableToBlueprint keeps the on-screen order on refetch, new ids last", () => {
    const g = (id: string, ruleIds: string[] = []) => ({
      id,
      name: id,
      rules: ruleIds.map((r) => ({ id: r, expression: "true" })),
    });
    const live = {
      ...baseBlueprint,
      ruleGroups: [g("g2", ["r2", "r1"]), g("g1")],
      ruleBundles: [
        { id: "b2", name: "b2", ruleGroupIds: [] },
        { id: "b1", name: "b1", ruleGroupIds: [] },
      ],
    } as unknown as BlueprintDefinition;
    // The server returns another order (stale or colliding displayOrder, edge order).
    const fetched = {
      ...baseBlueprint,
      ruleGroups: [g("g1"), g("g-new"), g("g2", ["r1", "r2", "r3"])],
      ruleBundles: [
        { id: "b1", name: "b1", ruleGroupIds: [] },
        { id: "b2", name: "b2", ruleGroupIds: [] },
      ],
    } as unknown as BlueprintDefinition;

    const next = applyDefaultEnableToBlueprint(fetched, live, false);
    expect(next.ruleGroups?.map((x) => x.id)).toEqual(["g2", "g1", "g-new"]);
    expect(next.ruleGroups?.[0]?.rules.map((r) => r.id)).toEqual(["r2", "r1", "r3"]);
    expect(next.ruleBundles?.map((x) => x.id)).toEqual(["b2", "b1"]);

    // A first load takes the server order.
    const first = applyDefaultEnableToBlueprint(fetched, live, true);
    expect(first.ruleGroups?.map((x) => x.id)).toEqual(["g1", "g-new", "g2"]);
  });

  it("detects incomplete shape and rule graph saves", () => {
    expect(isIncompleteShapeSave(40, 100)).toBe(true);
    expect(isIncompleteShapeSave(100, 100)).toBe(false);
    expect(isIncompleteShapeSave(100, 40)).toBe(false);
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

  it("adds the structure of a pending rule graph and keeps what the base holds", () => {
    const pending = {
      externalId: "bp-1",
      ruleGroups: [{ id: "g2", name: "New", rules: [] }],
      ruleBundles: [],
      shapeRuleGroups: { "shape-2": ["g2"] },
    } as unknown as BlueprintDefinition;
    expect(pendingRuleGraphMatchesBlueprint(pending, baseBlueprint, "bp-1")).toBe(true);
    const merged = mergePendingRuleGraphOntoBlueprint(baseBlueprint, pending, "bp-1");
    expect(merged.ruleGroups?.map((g) => g.id)).toEqual(["g1", "g2"]);
    expect(merged.ruleBundles).toEqual(baseBlueprint.ruleBundles);
    expect(merged.shapeRuleGroups).toEqual(baseBlueprint.shapeRuleGroups);
    expect(mergePendingRuleGraphOntoBlueprint(baseBlueprint, null)).toBe(baseBlueprint);
  });

  it("applyDefaultEnableToBlueprint is no-op without rule groups", () => {
    const empty = { ornateShapes: [] } as unknown as BlueprintDefinition;
    expect(applyDefaultEnableToBlueprint(empty, empty, true)).toBe(empty);
  });

  it("shapeHasRuleGroupAssignments returns false when empty", () => {
    expect(shapeHasRuleGroupAssignments({ shapeRuleGroups: {} } as BlueprintDefinition)).toBe(
      false
    );
  });

  it("countFlatOrnateShapes returns 0 for undefined shapes", () => {
    expect(countFlatOrnateShapes(undefined)).toBe(0);
  });

  it("applyDefaultEnableToBlueprint handles groups with no enabled/rules on refetch", () => {
    const def = {
      externalId: "bp-2",
      ruleGroups: [{ id: "g-new", name: "New Group" }],
      ruleBundles: [{ id: "b-new", name: "New Bundle" }],
    } as unknown as BlueprintDefinition;
    const live = { ...def, ruleGroups: [], ruleBundles: [] } as unknown as BlueprintDefinition;
    const result = applyDefaultEnableToBlueprint(def, live, false);
    expect(result.ruleGroups?.[0]?.enabled).toBe(false);
    expect(result.ruleBundles?.[0]?.enabled).toBe(false);
  });

  it("applyDefaultEnableToBlueprint handles rules without enabled flag on refetch", () => {
    const def = {
      externalId: "bp-3",
      ruleGroups: [
        {
          id: "g1",
          name: "G",
          enabled: true,
          rules: [{ id: "r1", expression: "x > 0" }],
        },
      ],
      ruleBundles: [],
    } as unknown as BlueprintDefinition;
    const live = {
      ...def,
      ruleGroups: [{ id: "g1", enabled: true, rules: [{ id: "r1" }] }],
    } as unknown as BlueprintDefinition;
    const result = applyDefaultEnableToBlueprint(def, live, false);
    expect(result.ruleGroups?.[0]?.rules?.[0]?.enabled).toBe(false);
  });

  it("applyDefaultEnableToBlueprint reconciles mismatched saved bundle/group states on refetch", () => {
    const def = {
      externalId: "bp-mismatch",
      ruleGroups: [
        {
          id: "g1",
          name: "G1",
          enabled: true,
          rules: [{ id: "r1", enabled: false }],
        },
      ],
      ruleBundles: [
        {
          id: "b1",
          name: "B1",
          enabled: true,
          ruleGroupIds: ["g1"],
        },
      ],
    } as unknown as BlueprintDefinition;

    // Server has g1 enabled: true (all rules false) and b1 enabled: true
    const result = applyDefaultEnableToBlueprint(def, null, false);
    // g1 has only false rules -> derived false
    expect(result.ruleGroups?.[0]?.enabled).toBe(false);
    // b1 has only disabled member g1 -> derived false
    expect(result.ruleBundles?.[0]?.enabled).toBe(false);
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

    it("returns Recoil itself when the snapshots hold nothing it lacks", () => {
      const recoil = bp([group("g1", false, ["r1"])]);
      expect(
        mergeLiveRuleToggleSource(recoil, bp([group("g1", true, ["r1"])]), null, undefined)
      ).toBe(recoil);
      expect(mergeLiveRuleToggleSource(recoil)).toBe(recoil);
    });

    it("keeps Recoil's flags and adds the groups, rules and bundles only a snapshot holds", () => {
      const recoil = bp([group("g1", false, ["r1"])]);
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

    it("works from the snapshots alone when Recoil holds nothing", () => {
      const merged = mergeLiveRuleToggleSource(
        undefined,
        bp([group("g1", true)]),
        bp([group("g2", true)])
      );
      expect(merged?.ruleGroups?.map((g) => g.id)).toEqual(["g1", "g2"]);
      expect(mergeLiveRuleToggleSource(undefined, null)).toBeUndefined();
    });
  });
});
