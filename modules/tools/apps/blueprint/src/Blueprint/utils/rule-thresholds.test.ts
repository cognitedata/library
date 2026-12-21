import { describe, expect, it } from "vitest";
import {
  isTsThresholdRuleGroupForSidebarAlerts,
  parseNumericThresholdFromExpression,
  parseRangeExpressionBoundaries,
  ruleFillSeverityRank,
} from "./rule-thresholds";

describe("rule-thresholds", () => {
  it("parses exceedance and in-range expression boundaries", () => {
    expect(parseRangeExpressionBoundaries("latest_value < 50 || latest_value > 120")).toEqual({
      min: 50,
      max: 120,
    });
    expect(parseRangeExpressionBoundaries("latest_value < 20 or latest_value > 100")).toEqual({
      min: 20,
      max: 100,
    });
    expect(parseRangeExpressionBoundaries("latest_value >= 50 && latest_value <= 120")).toEqual({
      min: 50,
      max: 120,
    });
  });

  it("recognizes TS threshold rule groups for sidebar alerts", () => {
    const group = {
      id: "rg-range",
      rules: [
        {
          type: "single",
          expression: "latest_value < 20 or latest_value > 100",
          propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" }],
        },
      ],
    } as never;
    expect(isTsThresholdRuleGroupForSidebarAlerts(group)).toBe(true);
  });

  it("parses numeric thresholds and ranks fill severity", () => {
    expect(parseNumericThresholdFromExpression("latest_value > 42.5")).toBe(42.5);
    expect(parseNumericThresholdFromExpression("status == 'OPEN'")).toBeNull();
    expect(ruleFillSeverityRank("#ef4444")).toBeGreaterThan(ruleFillSeverityRank("#22c55e"));
  });
});
