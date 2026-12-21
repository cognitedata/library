import { describe, expect, it, vi } from "vitest";

vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => nodes ?? [],
}));
import {
  type RuleGroupShapeMatch,
  applyResolvedValueFilter,
  ruleLabelMatchesValue,
  sortAndCapRuleGroupMatches,
} from "../Blueprint/agent/ruleGroupEvaluation";

function match(
  name: string,
  externalId?: string,
  resolved: Record<string, string | number> = {}
): RuleGroupShapeMatch {
  return { name, externalId: externalId ?? name, matchedRule: "Rule 1", resolvedValues: resolved };
}

describe("query_rule_group_intersection helpers", () => {
  it("filter key fuzzy-matched to resolvedValues key applies exact match", () => {
    const matches = [
      match("E-101", "e-101", { riskCat: "High" }),
      match("E-102", "e-102", { riskCat: "Low" }),
    ];
    expect(applyResolvedValueFilter(matches, { riskCategory: "High" }).map((m) => m.name)).toEqual([
      "E-101",
    ]);
    expect(applyResolvedValueFilter(matches, { completelyUnrelated: 300 })).toHaveLength(2);
  });

  it("ruleLabelMatchesValue matches RC-prefixed token in mid-name rule (RC1 → 1)", () => {
    expect(ruleLabelMatchesValue("Gov Economic Risk RC1 @ Site", "1")).toBe(true);
    expect(ruleLabelMatchesValue("Gov Economic Risk RC1 @ Site", "2")).toBe(false);
  });

  it("sortAndCapRuleGroupMatches fuzzy-matches sort key and caps top N", () => {
    const matches = [
      match("E-101", "e-101", { corrosionRateMpy: 25 }),
      match("E-102", "e-102", { corrosionRateMpy: 1 }),
      match("E-103", "e-103", { corrosionRateMpy: 9 }),
    ];
    const result = sortAndCapRuleGroupMatches(matches, "corrosionRate", 2);
    expect(result.sorted).toBe(true);
    expect(result.capped).toBe(true);
    expect(result.matches.map((m) => m.name)).toEqual(["E-101", "E-103"]);
  });
});
