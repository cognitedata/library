import { describe, expect, it } from "vitest";
import {
  getHiddenTimeSeriesPrefixes,
  getReportRiskSections,
  getRulesImportSheetNames,
  parseHiddenTimeSeriesPrefixes,
  parseReportRiskSections,
  parseRulesImportSheetNames,
} from "./customerSettings";

describe("customerSettings", () => {
  it("parses valid report risk sections and drops invalid or duplicate entries", () => {
    expect(parseReportRiskSections(undefined)).toEqual([]);
    const sections = parseReportRiskSections([
      {
        id: "safety",
        sectionLabel: "Safety Risk",
        ruleGroupNames: ["Safety Risk", " Safety risk (copy) "],
        criticalRuleNames: ["High"],
      },
      { id: "safety", sectionLabel: "Duplicate", ruleGroupNames: ["y"] },
      { id: "no-groups", sectionLabel: "No groups", ruleGroupNames: [] },
      "not an object",
    ]);
    expect(sections).toEqual([
      {
        id: "safety",
        sectionLabel: "Safety Risk",
        reportSubheading: "Safety Risk",
        ruleGroupNames: ["Safety Risk", "Safety risk (copy)"],
        criticalRuleNames: ["High"],
        warningRuleNames: [],
      },
    ]);
  });

  it("normalizes hidden time series prefixes and rules import sheet names", () => {
    expect(parseHiddenTimeSeriesPrefixes([" COPY- ", "", "copy-", 3, "old_"])).toEqual([
      "copy-",
      "old_",
    ]);
    expect(parseRulesImportSheetNames([" Rules ", "rules", "Limits", 7])).toEqual([
      "Rules",
      "Limits",
    ]);
    expect(Array.isArray(getReportRiskSections())).toBe(true);
    expect(Array.isArray(getHiddenTimeSeriesPrefixes())).toBe(true);
    expect(Array.isArray(getRulesImportSheetNames())).toBe(true);
  });
});
