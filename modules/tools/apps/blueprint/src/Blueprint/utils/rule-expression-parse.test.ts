import {
  evaluateRuleExpression,
  formatRuleExpressionProperty,
  formatRuleExpressionValue,
} from "@/Blueprint/utils/compileRuleExpression";
import { parsePropertyComparison } from "@/Blueprint/utils/rule-expression-parse";
import { describe, expect, it } from "vitest";

describe("rule-expression-parse", () => {
  it("parses multi-word quoted values without truncation", () => {
    const parsed = parsePropertyComparison('materialGroup == "Carbon Steel"', "materialGroup");
    expect(parsed).toEqual({ operator: "equal to", value: "Carbon Steel" });
  });

  it("parses legacy unquoted multi-word values", () => {
    const parsed = parsePropertyComparison("materialGroup == Carbon Steel", "materialGroup");
    expect(parsed).toEqual({ operator: "equal to", value: "Carbon Steel" });
  });

  it("parses punctuation-heavy material group values", () => {
    expect(
      parsePropertyComparison('materialGroup == "Cr-Mo Alloys Clad & Lined"', "materialGroup")
    ).toEqual({ operator: "equal to", value: "Cr-Mo Alloys Clad & Lined" });

    expect(parsePropertyComparison("materialGroup == Non-Metallics", "materialGroup")).toEqual({
      operator: "equal to",
      value: "Non-Metallics",
    });
  });

  it("parses bracketed spaced property names", () => {
    expect(parsePropertyComparison('[Material Group] == "Carbon Steel"', "Material Group")).toEqual(
      { operator: "equal to", value: "Carbon Steel" }
    );
  });

  it("round-trips drawer-built expressions through parse and eval", () => {
    const property = "materialGroup";
    const value = "Carbon Steel";
    const expression = `${formatRuleExpressionProperty(property)} == ${formatRuleExpressionValue(value)}`;
    expect(expression).toBe('materialGroup == "Carbon Steel"');
    expect(parsePropertyComparison(expression, property)).toEqual({
      operator: "equal to",
      value: "Carbon Steel",
    });
    expect(evaluateRuleExpression(expression, { materialGroup: "Carbon Steel" }, [property])).toBe(
      true
    );
  });
});
