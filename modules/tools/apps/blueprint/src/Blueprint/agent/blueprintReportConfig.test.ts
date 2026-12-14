import { parseReportRiskSections } from "@/config/customerSettings";
import { describe, expect, it } from "vitest";
import {
  blueprintReportEquipmentRiskHeadingLines,
  blueprintReportEquipmentRiskSectionLabels,
  getBlueprintReportEquipmentRiskSlot,
  matchBlueprintReportEquipmentRiskSlot,
  normalizeRuleGroupNameForReport,
} from "./blueprintReportConfig";

const SECTIONS = parseReportRiskSections([
  {
    id: "safety",
    sectionLabel: "Safety Risk Current",
    reportSubheading: "Highest Active Safety Risk",
    ruleGroupNames: ["Safety Risk Current", "Safety Unmitigated Risk"],
    criticalRuleNames: ["High"],
    warningRuleNames: ["Medium"],
  },
  {
    id: "likelihood",
    sectionLabel: "Likelihood of Failure",
    ruleGroupNames: ["Likelihood of Failure"],
  },
]);

describe("blueprintReportConfig", () => {
  it("normalizes rule group names for case-insensitive matching", () => {
    expect(normalizeRuleGroupNameForReport("  Safety   Risk Current ")).toBe("safety risk current");
  });

  it("matches every configured rule group alias to its section", () => {
    expect(matchBlueprintReportEquipmentRiskSlot("safety risk current", SECTIONS)).toBe("safety");
    expect(matchBlueprintReportEquipmentRiskSlot("Safety Unmitigated Risk", SECTIONS)).toBe(
      "safety"
    );
    expect(matchBlueprintReportEquipmentRiskSlot("Likelihood of Failure", SECTIONS)).toBe(
      "likelihood"
    );
    expect(matchBlueprintReportEquipmentRiskSlot("Other Group", SECTIONS)).toBeNull();
    expect(matchBlueprintReportEquipmentRiskSlot(undefined, SECTIONS)).toBeNull();
  });

  it("exposes section labels and headings for report tooling", () => {
    expect(blueprintReportEquipmentRiskSectionLabels(SECTIONS)).toEqual([
      "Safety Risk Current",
      "Likelihood of Failure",
    ]);
    expect(getBlueprintReportEquipmentRiskSlot("safety", SECTIONS)?.reportSubheading).toBe(
      "Highest Active Safety Risk"
    );
    expect(blueprintReportEquipmentRiskHeadingLines(SECTIONS)[1]).toContain(
      "#### Likelihood of Failure"
    );
  });

  it("has no sections, labels or headings when none are configured", () => {
    expect(matchBlueprintReportEquipmentRiskSlot("Safety Risk Current", [])).toBeNull();
    expect(blueprintReportEquipmentRiskSectionLabels([])).toEqual([]);
    expect(blueprintReportEquipmentRiskHeadingLines([])).toEqual([]);
    expect(getBlueprintReportEquipmentRiskSlot("safety", [])).toBeNull();
  });
});
