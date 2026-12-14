import {
  formatSpreadsheetImportThreshold,
  spreadsheetImportRuleNames,
} from "@/Blueprint/utils/spreadsheetImportRuleNames";
import { describe, expect, it } from "vitest";

describe("spreadsheetImportRuleNames", () => {
  it("returns exceedance / within range for range rows", () => {
    expect(spreadsheetImportRuleNames("range")).toEqual({
      breachName: "Exceedance",
      withinName: "Within range",
    });
  });

  it("returns min labels for min rows", () => {
    expect(spreadsheetImportRuleNames("min")).toEqual({
      breachName: "Below min",
      withinName: "At or above min",
    });
  });

  it("returns max labels for max rows", () => {
    expect(spreadsheetImportRuleNames("max")).toEqual({
      breachName: "Above max",
      withinName: "At or below max",
    });
  });
});

describe("formatSpreadsheetImportThreshold", () => {
  it("shows min value for min-only rows", () => {
    expect(
      formatSpreadsheetImportThreshold({
        rowType: "min",
        minValue: 10,
        maxValue: undefined,
      })
    ).toEqual({
      typeLabel: "Min",
      min: "10",
      max: "—",
      range: "—",
    });
  });

  it("shows max value for max-only rows", () => {
    expect(
      formatSpreadsheetImportThreshold({
        rowType: "max",
        minValue: undefined,
        maxValue: 100,
      })
    ).toEqual({
      typeLabel: "Max",
      min: "—",
      max: "100",
      range: "—",
    });
  });

  it("shows min, max, and range for range rows", () => {
    expect(
      formatSpreadsheetImportThreshold({
        rowType: "range",
        minValue: 10,
        maxValue: 100,
      })
    ).toEqual({
      typeLabel: "Range",
      min: "10",
      max: "100",
      range: "[10 – 100]",
    });
  });

  it("falls back to legacy value column for min/max rows", () => {
    expect(
      formatSpreadsheetImportThreshold({
        rowType: "min",
        value: 5,
        minValue: 5,
      })
    ).toEqual({
      typeLabel: "Min",
      min: "5",
      max: "—",
      range: "—",
    });
  });
});
