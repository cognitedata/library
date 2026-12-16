import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import { mergeImportedRuleBundle, mergeImportedRuleGroups } from "./rule-import-merge";

const group = (id: string, extra: Partial<RuleGroup> = {}): RuleGroup => ({
  id,
  name: id,
  rules: [],
  ...extra,
});
const bundle = (id: string, extra: Partial<RuleBundle> = {}): RuleBundle => ({
  id,
  name: id,
  ruleGroupIds: [],
  ...extra,
});

describe("mergeImportedRuleGroups", () => {
  it("adds only new groups, after the last order, and keeps the latest copy of the rest", () => {
    const latest = [
      group("g1", { displayOrder: 0, name: "edited while importing" }),
      group("g2", { displayOrder: 6 }),
    ];
    // The import returns the list it started from plus its groups.
    const returned = [group("g1", { name: "old" }), group("g2"), group("new-a"), group("new-b")];

    const merged = mergeImportedRuleGroups(latest, returned, ["new-a", "g1", "new-b", "missing"]);

    expect(merged.map((g) => [g.id, g.displayOrder])).toEqual([
      ["g1", 0],
      ["g2", 6],
      ["new-a", 7],
      ["new-b", 8],
    ]);
    expect(merged[0]?.name).toBe("edited while importing");
  });
});

describe("mergeImportedRuleBundle", () => {
  it("appends the imported bundle and keeps bundles the server list lacks", () => {
    const latest = [bundle("unsaved-local", { displayOrder: 0 })];
    expect(
      mergeImportedRuleBundle(latest, bundle("imported")).map((b) => [b.id, b.displayOrder])
    ).toEqual([
      ["unsaved-local", 0],
      ["imported", 1],
    ]);
  });

  it("leaves a bundle already on the blueprint as it is", () => {
    const latest = [bundle("b", { name: "local edit" })];
    expect(mergeImportedRuleBundle(latest, bundle("b", { name: "server" }))).toEqual(latest);
    expect(mergeImportedRuleBundle(latest, undefined)).toEqual(latest);
  });
});
