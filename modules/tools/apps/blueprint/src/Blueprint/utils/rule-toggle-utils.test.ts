import { describe, expect, it } from "vitest";
import {
  type ToggleRuleBundle,
  type ToggleRuleGroup,
  addedRuleGroupAssignments,
  disableImportedRuleGroup,
  isRuleGroupEffectivelyOff,
  isToggleOnlyChange,
  reconcileToggleHierarchy,
  withToggleFlagsFrom,
  withoutToggleFlags,
} from "./rule-toggle-utils";

describe("reconcileToggleHierarchy", () => {
  it("derives bundle enabled from member groups and disables groups when all rules are off", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g1", enabled: true, rules: [{ id: "r1", enabled: false }] },
      { id: "g2", enabled: true, rules: [{ id: "r2", enabled: true }] },
    ];
    const bundles: ToggleRuleBundle[] = [
      { id: "b1", enabled: true, ruleGroupIds: ["g1"] },
      { id: "b2", enabled: false, ruleGroupIds: ["g1", "g2"] },
    ];
    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleGroups[0]?.enabled).toBe(false);
    expect(result.ruleGroups[1]?.enabled).toBe(true);
    expect(result.ruleBundles[0]?.enabled).toBe(false);
    expect(result.ruleBundles[1]?.enabled).toBe(true);
  });

  it("returns unchanged references when nothing changed", () => {
    const groups: ToggleRuleGroup[] = [
      { id: "g1", enabled: true, rules: [{ id: "r1", enabled: true }] },
    ];
    const bundles: ToggleRuleBundle[] = [{ id: "b1", enabled: true, ruleGroupIds: ["g1"] }];
    const result = reconcileToggleHierarchy(groups, bundles);
    expect(result.ruleGroups).toBe(groups);
    expect(result.ruleBundles).toBe(bundles);
  });
});

describe("disableImportedRuleGroup & isRuleGroupEffectivelyOff", () => {
  it("disables imported group and rules without mutating input", () => {
    const group = { id: "g", enabled: true, rules: [{ id: "a", enabled: true }, { id: "b" }] };
    const out = disableImportedRuleGroup(group);
    expect(out.enabled).toBe(false);
    expect(out.rules.map((r) => r.enabled)).toEqual([false, false]);
    expect(group.enabled).toBe(true);
  });

  it("marks a group effectively off when it or all its bundles are off", () => {
    const bundles: ToggleRuleBundle[] = [
      { id: "b-off", enabled: false, ruleGroupIds: ["in-off", "in-both"] },
      { id: "b-on", enabled: true, ruleGroupIds: ["in-both"] },
    ];
    expect(isRuleGroupEffectivelyOff({ id: "x", enabled: false }, bundles)).toBe(true);
    expect(isRuleGroupEffectivelyOff({ id: "in-off", enabled: true }, bundles)).toBe(true);
    expect(isRuleGroupEffectivelyOff({ id: "in-both", enabled: true }, bundles)).toBe(false);
    expect(isRuleGroupEffectivelyOff({ id: "free", enabled: true }, bundles)).toBe(false);
  });
});

describe("toggle flag helpers & isToggleOnlyChange", () => {
  it("strips and copies toggle flags", () => {
    const group = { id: "g", name: "G", enabled: false, rules: [{ id: "r", enabled: true, x: 1 }] };
    expect(withoutToggleFlags(group)).toEqual({ id: "g", name: "G", rules: [{ id: "r", x: 1 }] });
    const out = withToggleFlagsFrom(
      [group],
      [{ id: "g", enabled: true, rules: [{ id: "r", enabled: false }] }]
    );
    expect(out?.[0]).toMatchObject({ id: "g", enabled: true, rules: [{ enabled: false }] });
    expect(addedRuleGroupAssignments({ a: ["g1"] }, { a: ["g1", "g2"], c: ["g3"] })).toEqual({
      a: ["g2"],
      c: ["g3"],
    });
  });

  it("detects toggle-only changes vs structural changes", () => {
    const before = {
      name: "bp",
      shapeRuleGroups: { s: ["g"] },
      ruleGroups: [
        { id: "g", enabled: false, rules: [{ id: "r", enabled: false, expression: "a > 1" }] },
      ],
      ruleBundles: [{ id: "b", enabled: false, ruleGroupIds: ["g"] }],
    };
    const toggled = {
      ...before,
      ruleGroups: [
        { id: "g", enabled: true, rules: [{ ...before.ruleGroups[0].rules[0], enabled: true }] },
      ],
      ruleBundles: [{ id: "b", enabled: true, ruleGroupIds: before.ruleBundles[0].ruleGroupIds }],
    };
    expect(isToggleOnlyChange(before, toggled)).toBe(true);
    expect(isToggleOnlyChange(before, { ...before, name: "other" })).toBe(false);
    expect(isToggleOnlyChange(before, undefined)).toBe(false);
  });
});
