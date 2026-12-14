import { describe, expect, it } from "vitest";
import {
  getHiddenTimeSeriesPrefixes,
  getReportRiskSections,
  getRulesImportSheetNames,
  parseHiddenTimeSeriesPrefixes,
  parseReportRiskSections,
  parseRulesImportSheetNames,
} from "./customerSettings";

describe("parseReportRiskSections", () => {
  it("returns an empty list when the setting is missing or not a list", () => {
    expect(parseReportRiskSections(undefined)).toEqual([]);
    expect(parseReportRiskSections(null)).toEqual([]);
    expect(parseReportRiskSections({ id: "x" })).toEqual([]);
  });

  it("keeps valid sections and fills optional lists", () => {
    const sections = parseReportRiskSections([
      {
        id: "safety",
        sectionLabel: "Safety Risk",
        reportSubheading: "Highest Safety Risk",
        ruleGroupNames: ["Safety Risk", " Safety risk (copy) "],
        criticalRuleNames: ["High"],
      },
    ]);
    expect(sections).toEqual([
      {
        id: "safety",
        sectionLabel: "Safety Risk",
        reportSubheading: "Highest Safety Risk",
        ruleGroupNames: ["Safety Risk", "Safety risk (copy)"],
        criticalRuleNames: ["High"],
        warningRuleNames: [],
      },
    ]);
  });

  it("uses the section label as the subheading when none is given", () => {
    const [section] = parseReportRiskSections([
      { id: "a", sectionLabel: "Pressure", ruleGroupNames: ["Pressure"] },
    ]);
    expect(section.reportSubheading).toBe("Pressure");
  });

  it("drops sections without an id, a label or any rule group name, and duplicate ids", () => {
    const sections = parseReportRiskSections([
      { sectionLabel: "No id", ruleGroupNames: ["x"] },
      { id: "no-label", ruleGroupNames: ["x"] },
      { id: "no-groups", sectionLabel: "No groups", ruleGroupNames: [] },
      { id: "ok", sectionLabel: "OK", ruleGroupNames: ["x"] },
      { id: "ok", sectionLabel: "Duplicate", ruleGroupNames: ["y"] },
      "not an object",
    ]);
    expect(sections.map((s) => s.id)).toEqual(["ok"]);
  });
});

describe("parseHiddenTimeSeriesPrefixes", () => {
  it("returns an empty list when the setting is missing or not a list", () => {
    expect(parseHiddenTimeSeriesPrefixes(undefined)).toEqual([]);
    expect(parseHiddenTimeSeriesPrefixes("copy-")).toEqual([]);
  });

  it("trims, lowercases and drops empty or duplicate prefixes", () => {
    expect(parseHiddenTimeSeriesPrefixes([" COPY- ", "", "copy-", 3, "old_"])).toEqual([
      "copy-",
      "old_",
    ]);
  });
});

describe("parseRulesImportSheetNames", () => {
  it("keeps names in order, trimmed, without case-insensitive duplicates", () => {
    expect(parseRulesImportSheetNames([" Rules ", "rules", "Limits", 7])).toEqual([
      "Rules",
      "Limits",
    ]);
    expect(parseRulesImportSheetNames(undefined)).toEqual([]);
  });
});

describe("bundled settings", () => {
  it("are always lists, whatever app.json holds", () => {
    expect(Array.isArray(getReportRiskSections())).toBe(true);
    expect(Array.isArray(getHiddenTimeSeriesPrefixes())).toBe(true);
    expect(Array.isArray(getRulesImportSheetNames())).toBe(true);
  });
});
