import { describe, expect, it } from "vitest";

import { formatRuleExpressionLabel, formatRuleLabel } from "./rule-expression-label";

const activitiesBinding = [
  {
    relationType: "reverse_direct" as const,
    property: "activities",
    relationFilterCondition: 'status == "COMP"',
  },
];

describe("formatRuleLabel — relation ANY/ALL boolean", () => {
  it('renders "any where" for activities_any == true with filter', () => {
    expect(formatRuleLabel("activities_any == true", activitiesBinding)).toBe(
      'Activities: any where status = "COMP"'
    );
  });

  it('renders "none where" for activities_any == false with filter', () => {
    expect(formatRuleLabel("activities_any == false", activitiesBinding)).toBe(
      'Activities: none where status = "COMP"'
    );
  });

  it('renders "not all where" for activities_all == false with filter', () => {
    expect(formatRuleLabel("activities_all == false", activitiesBinding)).toBe(
      'Activities: not all where status = "COMP"'
    );
  });

  it('renders "any where" for activities_any != false (double negation)', () => {
    expect(formatRuleLabel("activities_any != false", activitiesBinding)).toBe(
      'Activities: any where status = "COMP"'
    );
  });

  it("keeps threshold suffix when no relationFilterCondition", () => {
    expect(
      formatRuleLabel("activities_any == false", [
        { relationType: "reverse_direct", property: "activities" },
      ])
    ).toBe("Activities: any where = false");
  });

  it('renders "none where" for activities_none == true with filter', () => {
    expect(formatRuleLabel("activities_none == true", activitiesBinding)).toBe(
      'Activities: none where status = "COMP"'
    );
  });

  it("renders base ANY label when expression has no boolean comparison", () => {
    expect(formatRuleLabel("activities_any", activitiesBinding)).toBe(
      'Activities: any where status = "COMP"'
    );
  });
});

describe("formatRuleExpressionLabel", () => {
  it("humanizes camelCase identifiers and operators", () => {
    expect(formatRuleExpressionLabel("latest_value>=10&&status==Active")).toContain("Latest Value");
    expect(formatRuleExpressionLabel("")).toBe("");
    expect(formatRuleExpressionLabel(null)).toBe("");
  });

  it("formats COUNT/MIN/MAX relation suffixes", () => {
    expect(
      formatRuleLabel("activities_count > 2", [
        { relationType: "reverse_direct", property: "activities" },
      ])
    ).toBe("Activities: count > 2");
    expect(
      formatRuleLabel("pressure_min < 10", [
        { relationType: "reverse_direct", property: "pressure" },
      ])
    ).toContain("min");
  });
});
