/**
 * REGRESSION: query_rule_group_intersection server-side multi-group intersection.
 */

import { describe, expect, it, vi } from "vitest";

// Ornate drags in Konva canvas dependencies; a light stub keeps this unit test in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));
import {
  type RuleGroupShapeMatch,
  applyResolvedValueFilter,
  intersectMatchesByName,
  ruleLabelMatchesValue,
  sortAndCapRuleGroupMatches,
} from "../Blueprint/agent/ruleGroupEvaluation";

function match(
  name: string,
  externalId?: string,
  resolved: Record<string, string | number> = {}
): RuleGroupShapeMatch {
  return {
    name,
    externalId: externalId ?? name,
    matchedRule: "Rule 1",
    resolvedValues: resolved,
  };
}

describe("query_rule_group_intersection helpers", () => {
  it("two-condition intersection returns only shapes in both groups", () => {
    const groupA = [match("E-501A"), match("E-501B"), match("E-502")];
    const groupB = [match("E-501A"), match("E-502")];
    const result = intersectMatchesByName([groupA, groupB]);
    expect(result.map((m) => m.name).sort()).toEqual(["E-501A", "E-502"]);
  });

  it("intersection by externalId avoids duplicate-name inflation", () => {
    const groupA = [match("Pump-A", "ext-1"), match("Pump-A", "ext-2")];
    const groupB = [match("Pump-A", "ext-1")];
    const extIdsA = new Set(groupA.map((m) => m.externalId));
    const extIdsB = new Set(groupB.map((m) => m.externalId));
    const intersected = [...extIdsA].filter((id) => extIdsB.has(id));
    expect(intersected).toEqual(["ext-1"]);
    expect(intersectMatchesByName([groupA, groupB]).map((m) => m.name)).toEqual(["Pump-A"]);
  });

  it("shape in group A but not B is excluded", () => {
    const groupA = [match("E-501B")];
    const groupB = [match("E-501A")];
    const result = intersectMatchesByName([groupA, groupB]);
    expect(result).toHaveLength(0);
  });

  it("shape in both groups is included", () => {
    const groupA = [match("P-100")];
    const groupB = [match("P-100")];
    const result = intersectMatchesByName([groupA, groupB]);
    expect(result).toHaveLength(1);
    expect(result[0].name).toBe("P-100");
  });

  it("resolvedValueFilter within one group does not affect other group evaluation", () => {
    const groupMatches = [
      match("A", "a", { risk: 2 }),
      match("B", "b", { risk: 1 }),
      match("C", "c", { risk: 2 }),
    ];
    const filtered = applyResolvedValueFilter(groupMatches, { risk: 2 });
    expect(filtered.map((m) => m.name).sort()).toEqual(["A", "C"]);
    const otherGroup = [match("A", "a"), match("B", "b")];
    const intersected = intersectMatchesByName([filtered, otherGroup]);
    expect(intersected.map((m) => m.name)).toEqual(["A"]);
  });

  it("zero-match intersection returns empty array", () => {
    const result = intersectMatchesByName([[match("X")], [match("Y")]]);
    expect(result).toHaveLength(0);
  });

  it("filter key with no possible fuzzy match passes through (no false rejection)", () => {
    const matches = [
      match("E-101", "e-101", { operatingTemp: 355 }),
      match("E-102", "e-102", { operatingTemp: 265 }),
    ];
    const filtered = applyResolvedValueFilter(matches, { completelyUnrelated: 300 });
    expect(filtered).toHaveLength(2);
  });

  it("ruleLabelMatchesValue matches RC-prefixed token in mid-name rule (RC1 → 1)", () => {
    expect(ruleLabelMatchesValue("Gov Economic Risk RC1 @ Site", "1")).toBe(true);
    expect(ruleLabelMatchesValue("Gov Economic Risk RC2 @ Site", "2")).toBe(true);
    expect(ruleLabelMatchesValue("Gov Economic Risk RC1 @ Site", "2")).toBe(false);
  });

  it("ruleLabelMatchesValue still handles non-RC rules correctly", () => {
    expect(ruleLabelMatchesValue("Risk 2", "2")).toBe(true);
    expect(ruleLabelMatchesValue("High Risk", "High")).toBe(true);
    expect(ruleLabelMatchesValue("RC1", "1")).toBe(true);
  });

  it("filter key fuzzy-matched to resolvedValues key applies exact match", () => {
    const matches = [
      match("E-101", "e-101", { riskCat: "High" }),
      match("E-102", "e-102", { riskCat: "Low" }),
    ];
    const filtered = applyResolvedValueFilter(matches, { riskCategory: "High" });
    expect(filtered).toHaveLength(1);
    expect(filtered[0].name).toBe("E-101");
  });

  it("sortAndCapRuleGroupMatches fuzzy-matches sort key to resolvedValues key", () => {
    const matches = [
      match("E-101", "e-101", { corrosionRateMpy: 25 }),
      match("E-102", "e-102", { corrosionRateMpy: 6 }),
      match("E-103", "e-103", { corrosionRateMpy: 9 }),
    ];
    const result = sortAndCapRuleGroupMatches(matches, "corrosionRate", null);
    expect(result.sorted).toBe(true);
    expect(result.sortedByResolvedValueField).toBe("corrosionRateMpy");
    expect(result.matches.map((m) => m.name)).toEqual(["E-101", "E-103", "E-102"]);
  });

  it("sortAndCapRuleGroupMatches with topN and fuzzy key returns correct top N", () => {
    const matches = [
      match("E-101", "e-101", { corrosionRateMpy: 25 }),
      match("E-102", "e-102", { corrosionRateMpy: 1 }),
      match("E-103", "e-103", { corrosionRateMpy: 9 }),
    ];
    const result = sortAndCapRuleGroupMatches(matches, "corrosionRate", 2);
    expect(result.sorted).toBe(true);
    expect(result.capped).toBe(true);
    expect(result.matches).toHaveLength(2);
    expect(result.matches.map((m) => m.name)).toEqual(["E-101", "E-103"]);
  });

  it("sortAndCapRuleGroupMatches warns when sort key has no match", () => {
    const matches = [match("E-101", "e-101", { temperature: 500 })];
    const result = sortAndCapRuleGroupMatches(matches, "pressure", null);
    expect(result.sortWarning).toContain("pressure");
    expect(result.sortWarning).toContain("did not match");
    expect(result.sorted).toBe(false);
  });
});
