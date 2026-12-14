/**
 * REGRESSION: evaluate_rule_group handler-owned completeness and response shape.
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
import { LIST_RESULT_CAPS, applyListCap } from "../Blueprint/agent/listTruncation";
import {
  coerceResolvedContext,
  evaluateRuleExpressionForAgent,
  runFormatNormalizationPass,
  valuesEqualNormalized,
} from "../Blueprint/agent/ruleGroupEvaluation";
import type { Rule, RuleOutput } from "../Blueprint/typings";

describe("evaluate_rule_group completeness", () => {
  it("returns all matches when total exceeds old 200-item cap", () => {
    const items = Array.from({ length: 350 }, (_, i) => ({ id: i }));
    const result = applyListCap(items, LIST_RESULT_CAPS.evaluateRuleGroup);
    expect(result.truncated).toBe(false);
    expect(result.returnedCount).toBe(350);
    expect(result.items).toHaveLength(350);
    expect(LIST_RESULT_CAPS.evaluateRuleGroup).toBe(2000);
  });

  it("hard cap: >2000 matches sets truncated true without nextOffset", () => {
    const items = Array.from({ length: 2500 }, (_, i) => ({ id: i }));
    const result = applyListCap(items, LIST_RESULT_CAPS.evaluateRuleGroup);
    expect(result.truncated).toBe(true);
    expect(result.returnedCount).toBe(2000);
    expect(result.items).toHaveLength(2000);
    expect(result).not.toHaveProperty("nextOffset");
    expect(result).not.toHaveProperty("offset");
  });
});

describe("evaluate_rule_group response shape (Phase 2)", () => {
  it("normalization pass fires when primary yields 0; normalizedMatchCount > 0", () => {
    const rules: Rule<RuleOutput>[] = [
      {
        id: "r1",
        name: "RC1",
        expression: "governingX == RC1",
        type: "single",
        propertyBinding: [],
        output: { fill: "#ff0000" },
      },
    ];
    const normalized = runFormatNormalizationPass(rules, [
      {
        name: "Pump-A",
        externalId: "pump-a",
        resolvedValues: { governingX: "1" },
      },
    ]);
    expect(normalized.length).toBeGreaterThan(0);
    expect(normalized[0].matchedRule).toBe("RC1");
    expect(normalized[0].name).toBe("Pump-A");
  });

  it("numeric coercion: rule RC1, value 1 matches via coerced filtrex context", () => {
    const rules: Rule<RuleOutput>[] = [
      {
        id: "r1",
        name: "RC1",
        expression: "governingX == 1",
        type: "single",
        propertyBinding: [],
        output: { fill: "#ff0000" },
      },
    ];
    const coerced = coerceResolvedContext({ governingX: "1" });
    expect(coerced.governingX).toBe(1);
    const normalized = runFormatNormalizationPass(rules, [
      {
        name: "E-101",
        externalId: "e-101",
        resolvedValues: { governingX: "1" },
      },
    ]);
    expect(normalized).toHaveLength(1);
    expect(normalized[0].matchedRule).toBe("RC1");
  });

  it("valuesEqualNormalized treats string 1 and number 1 as equal", () => {
    expect(valuesEqualNormalized("1", 1)).toBe(true);
    expect(valuesEqualNormalized("RC1", "rc1")).toBe(true);
  });

  it("normalized matches include externalId but omit fill, occurrenceCount, resourceType", () => {
    const rules: Rule<RuleOutput>[] = [
      {
        id: "r1",
        name: "High",
        expression: "risk > 0",
        type: "single",
        propertyBinding: [],
        output: { fill: "#ff0000" },
      },
    ];
    const normalized = runFormatNormalizationPass(rules, [
      {
        name: "Tank-1",
        externalId: "tank-1",
        resolvedValues: { risk: 5 },
      },
    ]);
    for (const m of normalized) {
      expect(m.externalId).toBe("tank-1");
      expect(m).not.toHaveProperty("resourceType");
      expect(m).not.toHaveProperty("fill");
      expect(m).not.toHaveProperty("occurrenceCount");
      expect(m).not.toHaveProperty("unmatchedWithData");
      expect(m).toHaveProperty("name");
      expect(m).toHaveProperty("matchedRule");
      expect(m).toHaveProperty("resolvedValues");
    }
  });
});

describe("evaluateRuleExpressionForAgent — gradient split and expression variable alias", () => {
  it("gradient rule: splits 'a <= x <= b' correctly — value in range", () => {
    expect(
      evaluateRuleExpressionForAgent("0 <= operatingTemperature <= 1000", "gradient", {
        operatingTemperature: 500,
      })
    ).toBe(true);
  });

  it("gradient rule: value above max → false", () => {
    expect(
      evaluateRuleExpressionForAgent("0 <= operatingTemperature <= 1000", "gradient", {
        operatingTemperature: 1200,
      })
    ).toBe(false);
  });

  it("missing key returns false without alias injection", () => {
    expect(
      evaluateRuleExpressionForAgent("operatingTemperature > 300", "single", { operatingTemp: 355 })
    ).toBe(false);
    expect(
      evaluateRuleExpressionForAgent("0 <= operatingTemperature <= 1000", "gradient", {
        operatingTemp: 500,
      })
    ).toBe(false);
  });

  it("alias injection makes missing key evaluate correctly", () => {
    const context: Record<string, string | number> = { operatingTemp: 500 };
    context.operatingTemperature = context.operatingTemp;
    expect(
      evaluateRuleExpressionForAgent("0 <= operatingTemperature <= 1000", "gradient", context)
    ).toBe(true);
    expect(evaluateRuleExpressionForAgent("operatingTemperature > 300", "single", context)).toBe(
      true
    );
    expect(evaluateRuleExpressionForAgent("operatingTemperature > 600", "single", context)).toBe(
      false
    );
  });
});
