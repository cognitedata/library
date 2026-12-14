import { makeAppSettings, makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { describe, expect, it, vi } from "vitest";
import { buildBlueprintRichPreamble } from "./blueprintToolHandlers";
import { buildTerminologyPreambleLines } from "./customerVocabulary";

// Collaborator is a static import with no injection seam; stubbed to control customer vocabulary.
vi.mock("@/config/loadCustomerConfig", () => ({
  getCustomerVocabulary: () => ({
    abbreviations: [
      { term: "WO", definition: "Work order linked to an asset" },
      { term: "Risk", definition: "Unmitigated risk score" },
    ],
    rankingHints: [],
    unitMap: [],
  }),
}));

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

const appDm = makeAppSettings();

describe("buildBlueprintRichPreamble", () => {
  const bp = makeBlueprintDefinition({
    name: "Test BP",
    ruleGroups: [
      makeRuleGroup({
        id: "g1",
        name: "Safety Risk",
        rules: [
          {
            id: "r1",
            type: "single",
            expression: "risk == 2",
            output: { fill: "#ff0000" },
            propertyBinding: [
              {
                space: "sp",
                view: "Asset",
                version: "v1",
                property: "risk",
                extractor: "CURRENT_VALUE",
              },
            ],
          },
        ],
      }),
    ],
  });

  it("default preamble excludes Live evaluation summary and tg leaks", () => {
    const text = buildBlueprintRichPreamble(bp, [], appDm, "default");
    expect(text).not.toContain("Live evaluation summary");
    expect(text).not.toContain("tg:");
    expect(text).not.toContain("assetExternalIds (");
    expect(text).toContain("Blueprint IDs NOT in this preamble.");
    expect(text).toMatch(/unique assets/);
    expect(text).not.toContain("Legend:");
    expect(text).not.toContain("CanvasShape.blueprint equals value:");
    expect(text).not.toContain("Rule-bound values:");
    expect(text).toContain("Rule group catalog — copy exact name into evaluate_rule_group:");
    expect(text).toContain('"Safety Risk"');
    expect(text.split("\n").find((line) => line.startsWith("Blueprint IDs"))).toBe(
      "Blueprint IDs NOT in this preamble."
    );
    expect(text).not.toContain("query_blueprint_data_model");
    expect(text).toContain("Terminology:");
    expect(text).toContain("WO = Work order linked to an asset");
    expect(text).not.toContain("vocabulary only");
    expect(text).not.toContain("## Reminders");
    expect(text).not.toMatch(/listviews|searchinstances/i);
    expect(text).not.toContain("For historical exceedance queries (any operating limit violations");
  });

  it("terminology block renders loaded customer vocabulary", () => {
    expect(
      buildTerminologyPreambleLines({
        abbreviations: [
          { term: "WO", definition: "Work order linked to an asset" },
          { term: "Risk", definition: "Unmitigated risk score" },
        ],
        rankingHints: [],
        unitMap: [],
      })
    ).toEqual([
      "",
      "Terminology:",
      "- WO = Work order linked to an asset",
      "- Risk = Unmitigated risk score",
    ]);
  });

  it("report preamble matches default slim shape (no live eval summary)", () => {
    const text = buildBlueprintRichPreamble(bp, [], appDm, "report");
    expect(text).not.toContain("Live evaluation summary");
    expect(text).toContain("Rule group catalog — copy exact name into evaluate_rule_group:");
  });

  it("write preamble includes verbatim bindings and tier-3 detail", () => {
    const text = buildBlueprintRichPreamble(bp, [], appDm, "write");
    expect(text).toContain("Verbatim bindings on this blueprint:");
    expect(text).toContain("Rule detail (expressions + bindings");
    expect(text).toContain('[G] "Safety Risk"');
    expect(text).not.toContain("## Reminders");
  });
});
