import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { afterEach, describe, expect, it, vi } from "vitest";
import { handleGetBlueprintReportData } from "./blueprintToolHandlers";

vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => (nodes ? [...nodes] : []),
}));

vi.mock("@/Blueprint/utils/relation-query", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/Blueprint/utils/relation-query")>()),
  queryReverseRelationsBatch: vi.fn().mockResolvedValue(new Map()),
}));

describe("handleGetBlueprintReportData", () => {
  afterEach(() => {
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("returns alertingRules for enabled canvas evaluation and notes when none alert", async () => {
    const enabled: RuleGroup = {
      id: "g-on",
      name: "Risk On",
      enabled: true,
      rules: [{ id: "r1", name: "High", expression: "true", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;
    const bp = {
      name: "Test BP",
      ruleGroups: [enabled],
      ruleBundles: [],
      shapeRuleGroups: { s1: ["g-on"] },
      ornateShapes: [
        { attrs: { id: "s1", coreAssetExternalId: "ext-s1", coreAssetName: "E-1", x: 0, y: 0 } },
      ],
    } as unknown as BlueprintDefinition;

    const sdk = createMockCogniteClient();
    const evalRows: Array<{ shapeKey: string; output: RuleOutput[]; errors: string[] }> = [
      { shapeKey: "s1", output: [{ id: "g-on", fill: "#f00" }], errors: [] },
    ];
    const res = await handleGetBlueprintReportData(bp, evalRows, sdk);
    expect(res.ok).toBe(true);
    const payload = JSON.parse(res.text) as {
      alertingRules: Array<{ ruleGroupName?: string; assets: string[] }>;
    };
    expect(payload.alertingRules[0]?.ruleGroupName).toBe("Risk On");
    expect(payload.alertingRules[0]?.assets).toContain("E-1");

    const empty = await handleGetBlueprintReportData(bp, [], sdk);
    expect(empty.ok).toBe(true);
    expect(
      (JSON.parse(empty.text) as { notes?: { noAlertingShapes?: boolean } }).notes?.noAlertingShapes
    ).toBe(true);
  });
});
