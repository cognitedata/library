import type { BlueprintDefinition } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  forgetRemovedRuleGroups,
  markRemovedRuleGroupsSaved,
  recordRemovedRuleGroups,
  settleRemovedRuleGroups,
  withoutRemovedRuleGroups,
} from "./removed-rule-groups";

const definition = {
  externalId: "bp",
  ruleGroups: [
    { id: "a", name: "A", rules: [] },
    { id: "b", name: "B", rules: [] },
  ],
  ruleBundles: [{ id: "bundle", name: "Bundle", ruleGroupIds: ["a", "b"] }],
  shapeRuleGroups: { s1: ["a"], s2: ["a", "b"] },
} as unknown as BlueprintDefinition;

describe("removed rule groups", () => {
  it("drops the groups, their bundle memberships and their shape assignments", () => {
    const next = withoutRemovedRuleGroups(definition, new Set(["a"]));
    expect(next?.ruleGroups?.map((g) => g.id)).toEqual(["b"]);
    expect(next?.ruleBundles?.[0]?.ruleGroupIds).toEqual(["b"]);
    expect(next?.shapeRuleGroups).toEqual({ s2: ["b"] });
  });

  it("returns the same object when nothing is removed", () => {
    expect(withoutRemovedRuleGroups(definition, new Set())).toBe(definition);
    expect(withoutRemovedRuleGroups(definition, new Set(["zzz"]))).toBe(definition);
  });

  it("keeps a record until a saved removal is gone from a server snapshot", () => {
    const recorded = recordRemovedRuleGroups([], ["a"]);
    expect(settleRemovedRuleGroups(recorded, new Set())).toEqual([{ id: "a", saved: false }]);
    const saved = markRemovedRuleGroupsSaved(recorded, ["a"]);
    expect(settleRemovedRuleGroups(saved, new Set(["a"]))).toBe(saved);
    expect(settleRemovedRuleGroups(saved, new Set(["b"]))).toEqual([]);
  });

  it("forgets a group the user brought back", () => {
    expect(forgetRemovedRuleGroups(recordRemovedRuleGroups([], ["a", "b"]), ["a"])).toEqual([
      { id: "b", saved: false },
    ]);
  });
});
