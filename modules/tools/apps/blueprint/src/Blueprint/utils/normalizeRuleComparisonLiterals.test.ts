import { normalizeRuleComparisonLiterals } from "@/Blueprint/utils/normalizeRuleComparisonLiterals";
import { describe, expect, it } from "vitest";

describe("normalizeRuleComparisonLiterals", () => {
  it("returns empty string unchanged", () => {
    expect(normalizeRuleComparisonLiterals("")).toBe("");
    expect(normalizeRuleComparisonLiterals("   ")).toBe("");
  });

  it("quotes unquoted comparison literals on the RHS", () => {
    expect(normalizeRuleComparisonLiterals("name == KA", ["name"])).toBe('name == "KA"');
  });

  it("quotes unquoted comparison literals on the LHS when RHS is binding", () => {
    expect(normalizeRuleComparisonLiterals("KA == name", ["name"])).toBe('"KA" == name');
  });

  it("does not quote numeric LHS when RHS is binding", () => {
    expect(normalizeRuleComparisonLiterals("42 == name", ["name"])).toBe("42 == name");
  });

  it("quotes N/A via normaliseRuleExpression", () => {
    expect(normalizeRuleComparisonLiterals("value == N/A", ["value"])).toBe('value == "N/A"');
  });

  it("leaves two binding names unchanged", () => {
    expect(normalizeRuleComparisonLiterals("a == b", ["a", "b"])).toBe("a == b");
  });
});
