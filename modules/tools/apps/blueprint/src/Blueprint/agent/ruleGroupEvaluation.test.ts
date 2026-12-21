import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";
import {
  evaluateOneRuleGroup,
  evaluateRuleExpressionForAgent,
  parseAssetNameQueries,
  valuesEqualNormalized,
} from "./ruleGroupEvaluation";

vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => (nodes ? [...nodes] : []),
}));

vi.mock("@/Blueprint/utils/relation-query", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/Blueprint/utils/relation-query")>()),
  queryReverseRelationsBatch: vi.fn().mockResolvedValue(new Map()),
}));

describe("ruleGroupEvaluation", () => {
  it("evaluateRuleExpressionForAgent evaluates numeric expressions and normalizes values", () => {
    expect(evaluateRuleExpressionForAgent("pressure > 50", "single", { pressure: 75 })).toBe(true);
    expect(evaluateRuleExpressionForAgent("pressure > 50", "single", { pressure: 25 })).toBe(false);
    expect(valuesEqualNormalized("Pump A", "pump a")).toBe(true);
  });

  it("parseAssetNameQueries extracts parenthesized canonical name", () => {
    expect(parseAssetNameQueries("Main Pump (P-101)")).toEqual(["P-101", "Main Pump"]);
    expect(parseAssetNameQueries("   ")).toEqual([]);
  });

  it("evaluateOneRuleGroup returns error when rule group name is missing or unknown", async () => {
    const sdk = createMockCogniteClient();
    const bp = makeBlueprintDefinition({ ruleGroups: [] });
    expect((await evaluateOneRuleGroup({ ruleGroupName: "" }, bp, sdk)).ok).toBe(false);
    expect((await evaluateOneRuleGroup({ ruleGroupName: "Unknown" }, bp, sdk)).ok).toBe(false);
  });
});
