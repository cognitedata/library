import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils";
import { describe, expect, it } from "vitest";
import {
  StructuralSaveWaiters,
  restoreRemovedRuleGraph,
  restoreRemovedRules,
  withdrawImportedRuleGraph,
} from "./structural-save";

const bp = (over: Partial<BlueprintDefinition>) => makeBlueprintDefinition(over);

describe("StructuralSaveWaiters", () => {
  it("a save covering a later sequence settles the earlier waiters too", async () => {
    const waiters = new StructuralSaveWaiters();
    const first = waiters.wait(1);
    const second = waiters.wait(2);
    const third = waiters.wait(3);
    expect(waiters.settle(2)).toBe(2);
    await expect(first).resolves.toBeUndefined();
    await expect(second).resolves.toBeUndefined();
    expect(waiters.size).toBe(1);
    waiters.settle(3, new Error("nope"));
    await expect(third).rejects.toThrow("nope");
  });

  it("does not raise an unhandled rejection for a caller that ignores the result", async () => {
    const waiters = new StructuralSaveWaiters();
    waiters.wait(1);
    waiters.settle(1, new Error("ignored"));
    await Promise.resolve();
  });
});

describe("restoreRemovedRuleGraph", () => {
  it("puts a removed group back at its old position, in its bundle and on its shapes", () => {
    const a = makeRuleGroup({ id: "a" });
    const b = makeRuleGroup({ id: "b" });
    const c = makeRuleGroup({ id: "c" });
    const before = bp({
      ruleGroups: [a, b, c],
      ruleBundles: [{ id: "bun", name: "B", ruleGroupIds: ["a", "b", "c"] }],
      shapeRuleGroups: { s1: ["b", "c"], s2: ["a"] },
    });
    const latest = bp({
      ruleGroups: [a, c],
      ruleBundles: [{ id: "bun", name: "B", ruleGroupIds: ["a", "c"] }],
      shapeRuleGroups: { s1: ["c"], s2: ["a"] },
    });

    const restored = restoreRemovedRuleGraph(before, latest, { groupIds: ["b"] });

    expect(restored.ruleGroups?.map((g) => g.id)).toEqual(["a", "b", "c"]);
    expect(restored.ruleBundles?.[0].ruleGroupIds).toEqual(["a", "b", "c"]);
    expect(restored.shapeRuleGroups?.s1).toEqual(["c", "b"]);
  });

  it("keeps groups added since and brings a removed bundle back", () => {
    const a = makeRuleGroup({ id: "a" });
    const fresh = makeRuleGroup({ id: "fresh" });
    const before = bp({
      ruleGroups: [a],
      ruleBundles: [{ id: "bun", name: "B", ruleGroupIds: ["a"] }],
    });
    const latest = bp({ ruleGroups: [fresh], ruleBundles: [] });

    const restored = restoreRemovedRuleGraph(before, latest, {
      groupIds: ["a"],
      bundleIds: ["bun"],
    });

    expect(restored.ruleGroups?.map((g) => g.id)).toEqual(["a", "fresh"]);
    expect(restored.ruleBundles?.map((x) => x.id)).toEqual(["bun"]);
  });
});

describe("withdrawImportedRuleGraph", () => {
  it("removes the added groups, the bundle, memberships and assignments", () => {
    const latest = bp({
      ruleGroups: [makeRuleGroup({ id: "keep" }), makeRuleGroup({ id: "new" })],
      ruleBundles: [
        { id: "bun-new", name: "N", ruleGroupIds: ["new"] },
        { id: "other", name: "O", ruleGroupIds: ["keep", "new"] },
      ],
      shapeRuleGroups: { s1: ["new"], s2: ["keep", "new"] },
    });
    const out = withdrawImportedRuleGraph(latest, { groupIds: ["new"], bundleId: "bun-new" });
    expect(out.ruleGroups?.map((g) => g.id)).toEqual(["keep"]);
    expect(out.ruleBundles?.map((x) => [x.id, x.ruleGroupIds])).toEqual([["other", ["keep"]]]);
    expect(out.shapeRuleGroups).toEqual({ s2: ["keep"] });
  });
});

describe("restoreRemovedRules", () => {
  it("re-inserts a removed rule at its old place and renumbers priorities", () => {
    const r1 = makeRule({ id: "r1" });
    const r2 = makeRule({ id: "r2" });
    const r3 = makeRule({ id: "r3" });
    const before: RuleGroup = { ...makeRuleGroup({ id: "g" }), rules: [r1, r2, r3] };
    const latest = bp({ ruleGroups: [{ ...before, rules: [r1, r3] }] });
    const out = restoreRemovedRules(before, latest, new Set(["r2"]));
    expect(out.ruleGroups?.[0].rules.map((r) => [r.id, r.priority])).toEqual([
      ["r1", 0],
      ["r2", 1],
      ["r3", 2],
    ]);
  });
});
