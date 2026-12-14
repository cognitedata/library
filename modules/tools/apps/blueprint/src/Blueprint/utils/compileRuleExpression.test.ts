import {
  bracketizeKnownProperties,
  compileRuleExpression,
  evaluateRuleExpression,
  findMissingRuleBindings,
  formatRuleExpressionProperty,
  formatRuleExpressionValue,
  normaliseRuleExpression,
} from "@/Blueprint/utils/compileRuleExpression";
import { describe, expect, it } from "vitest";

describe("normaliseRuleExpression", () => {
  it("converts && and || to and/or", () => {
    expect(normaliseRuleExpression("a == 1 && b == 2")).toBe("a == 1 and b == 2");
    expect(normaliseRuleExpression("a == 1 || b == 2")).toBe("a == 1 or b == 2");
  });

  it("quotes multi-word comparison literals", () => {
    expect(normaliseRuleExpression("status == EDD N/A")).toBe('status == "EDD N/A"');
  });

  it("quotes bare N/A operands", () => {
    expect(normaliseRuleExpression("value == N/A")).toBe('value == "N/A"');
    expect(normaliseRuleExpression("N/A == value")).toBe('"N/A" == value');
  });

  it("quotes comparison values with punctuation", () => {
    expect(normaliseRuleExpression("materialGroup == Cr-Mo Alloys Clad & Lined")).toBe(
      'materialGroup == "Cr-Mo Alloys Clad & Lined"'
    );
    expect(normaliseRuleExpression("materialGroup == Non-Metallics")).toBe(
      'materialGroup == "Non-Metallics"'
    );
    expect(normaliseRuleExpression("materialGroup == Clad & Lined")).toBe(
      'materialGroup == "Clad & Lined"'
    );
  });
});

describe("bracketizeKnownProperties", () => {
  it("wraps spaced property names outside quotes", () => {
    expect(bracketizeKnownProperties("Material Group == Carbon Steel", ["Material Group"])).toBe(
      "[Material Group] == Carbon Steel"
    );
    expect(bracketizeKnownProperties('status == "Material Group"', ["Material Group"])).toBe(
      'status == "Material Group"'
    );
    expect(
      bracketizeKnownProperties('[Material Group] == "Carbon Steel"', ["Material Group"])
    ).toBe('[Material Group] == "Carbon Steel"');
  });
});

describe("formatRuleExpressionProperty and formatRuleExpressionValue", () => {
  it("brackets spaced properties and quotes string values", () => {
    expect(formatRuleExpressionProperty("materialGroup")).toBe("materialGroup");
    expect(formatRuleExpressionProperty("Material Group")).toBe("[Material Group]");
    expect(formatRuleExpressionValue("Carbon Steel")).toBe('"Carbon Steel"');
    expect(formatRuleExpressionValue("10")).toBe("10");
  });
});

describe("compileRuleExpression", () => {
  it("evaluates unquoted string literals via unknown identifier fallback", () => {
    const evalFn = compileRuleExpression("status == Active");
    expect(evalFn({ status: "Active" })).toBe(true);
    expect(evalFn({ status: "Inactive" })).toBe(false);
  });

  it("evaluates numeric comparisons with coerced context", () => {
    const evalFn = compileRuleExpression("governingX == 1");
    expect(evalFn({ governingX: 1 })).toBe(true);
    expect(evalFn({ governingX: "1" })).toBe(true);
  });

  it("evaluates threshold rules", () => {
    expect(evaluateRuleExpression("risk > 0", { risk: 5 })).toBe(true);
    expect(evaluateRuleExpression("risk > 0", { risk: 0 })).toBe(false);
  });

  it("evaluates gradient range parts", () => {
    const ctx = { temperature: 50 };
    expect(evaluateRuleExpression("0 <= temperature", ctx)).toBe(true);
    expect(evaluateRuleExpression("temperature <= 100", ctx)).toBe(true);
    expect(evaluateRuleExpression("temperature <= 40", ctx)).toBe(false);
  });

  it("evaluates and/or/not", () => {
    expect(evaluateRuleExpression("a == 1 and b == 2", { a: 1, b: 2 })).toBe(true);
    expect(evaluateRuleExpression("a == 1 and b == 3", { a: 1, b: 2 })).toBe(false);
    expect(evaluateRuleExpression("a == 1 or b == 3", { a: 1, b: 2 })).toBe(true);
    expect(evaluateRuleExpression("not a == 1", { a: 2 })).toBe(true);
  });

  it("matches RC-style labels case-insensitively", () => {
    expect(evaluateRuleExpression("label == RC1", { label: "rc1" })).toBe(true);
  });

  it("evaluates N/A comparison literals", () => {
    expect(evaluateRuleExpression("value == N/A", { value: "N/A" })).toBe(true);
    expect(evaluateRuleExpression("value == N/A", { value: "n/a" })).toBe(true);
    expect(evaluateRuleExpression("value == N/A", { value: "Active" })).toBe(false);
    expect(evaluateRuleExpression("N/A == value", { value: "N/A" })).toBe(true);
    expect(evaluateRuleExpression('value == "N/A"', { value: "N/A" })).toBe(true);
  });

  it("returns false for invalid expressions", () => {
    expect(evaluateRuleExpression("", { a: 1 })).toBe(false);
    expect(evaluateRuleExpression("(((", { a: 1 })).toBe(false);
  });

  it("evaluates materialGroup rules with spaced and punctuation values (Metallurgy)", () => {
    const ctx = { materialGroup: "Carbon Steel" };
    expect(evaluateRuleExpression("materialGroup == Carbon Steel", ctx, ["materialGroup"])).toBe(
      true
    );
    expect(
      evaluateRuleExpression(
        "materialGroup == Austenitic Stainless Steel",
        { materialGroup: "Austenitic Stainless Steel" },
        ["materialGroup"]
      )
    ).toBe(true);
    expect(
      evaluateRuleExpression(
        "materialGroup == Cr-Mo Alloys Clad & Lined",
        { materialGroup: "Cr-Mo Alloys Clad & Lined" },
        ["materialGroup"]
      )
    ).toBe(true);
    expect(
      evaluateRuleExpression("materialGroup == Non-Metallics", { materialGroup: "Non-Metallics" }, [
        "materialGroup",
      ])
    ).toBe(true);
    expect(
      evaluateRuleExpression(
        "materialGroup == Iron Alloys or materialGroup == Aluminum Alloys",
        { materialGroup: "Aluminum Alloys" },
        ["materialGroup"]
      )
    ).toBe(true);
  });

  it("evaluates bracketed spaced property names with knownProperties", () => {
    const ctx = { "Material Group": "Carbon Steel" };
    expect(evaluateRuleExpression("Material Group == Carbon Steel", ctx, ["Material Group"])).toBe(
      true
    );
    expect(
      evaluateRuleExpression('[Material Group] == "Carbon Steel"', ctx, ["Material Group"])
    ).toBe(true);
  });
});

describe("findMissingRuleBindings", () => {
  it("does not flag N/A as a missing binding (unquoted or quoted)", () => {
    expect(findMissingRuleBindings("value == N/A", ["value"])).toEqual([]);
    expect(findMissingRuleBindings('value == "N/A"', ["value"])).toEqual([]);
    expect(findMissingRuleBindings("N/A == value", ["value"])).toEqual([]);
    expect(findMissingRuleBindings('status == "EDD N/A"', ["status"])).toEqual([]);
  });

  it("flags unbound variables that are not comparison literals", () => {
    expect(findMissingRuleBindings("value == Active", ["Values"])).toEqual(["value", "Active"]);
    expect(findMissingRuleBindings("a == b", ["a", "b"])).toEqual([]);
  });

  it("does not flag spaced property names when bracketized via knownProperties", () => {
    expect(
      findMissingRuleBindings(
        "Material Group == Carbon Steel",
        ["Material Group"],
        ["Material Group"]
      )
    ).toEqual([]);
    expect(
      findMissingRuleBindings("materialGroup == Carbon Steel", ["materialGroup"], ["materialGroup"])
    ).toEqual([]);
  });

  it("does not flag multi-clause OR chains with unquoted single-word values", () => {
    expect(
      findMissingRuleBindings(
        "materialGroup == Alpha or materialGroup == Beta or materialGroup == Gamma",
        ["materialGroup"],
        ["materialGroup"]
      )
    ).toEqual([]);
    expect(
      findMissingRuleBindings(
        "materialGroup == Gasket or materialGroup == Others or materialGroup == Natural or materialGroup == Non-metallics or materialGroup == Civil",
        ["materialGroup"],
        ["materialGroup"]
      )
    ).toEqual([]);
  });

  it("does not flag mixed single-word and multi-word OR chains", () => {
    expect(
      findMissingRuleBindings(
        "materialGroup == Carbon Steel or materialGroup == Gasket or materialGroup == Iron Alloys",
        ["materialGroup"],
        ["materialGroup"]
      )
    ).toEqual([]);
    expect(
      findMissingRuleBindings(
        'materialGroup == "Gasket" or materialGroup == "Others" or materialGroup == "Non-metallics"',
        ["materialGroup"],
        ["materialGroup"]
      )
    ).toEqual([]);
  });

  it("still flags genuinely unbound properties", () => {
    expect(findMissingRuleBindings("unknownProp == Active", ["materialGroup"])).toEqual([
      "unknownProp",
      "Active",
    ]);
    expect(
      findMissingRuleBindings("materialGroup == Active and otherProp > 0", ["materialGroup"])
    ).toEqual(["otherProp"]);
  });
});

describe("compileRuleExpression comparison operators", () => {
  it("evaluates inequality and bound comparisons", () => {
    expect(evaluateRuleExpression("risk != 0", { risk: 1 })).toBe(true);
    expect(evaluateRuleExpression("risk <= 5", { risk: 5 })).toBe(true);
    expect(evaluateRuleExpression("risk >= 5", { risk: 4 })).toBe(false);
    expect(evaluateRuleExpression("not risk == 1", { risk: 2 })).toBe(true);
  });
});
