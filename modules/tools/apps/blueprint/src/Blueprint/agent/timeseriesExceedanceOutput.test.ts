import { describe, expect, it } from "vitest";
import {
  type ModeBExceedanceItem,
  countModeBItemsWithExceedances,
  formatModeBExceedanceItem,
} from "./timeseriesExceedanceOutput";

const samplePoint = {
  timestamp: "2024-07-03T18:00:00.000Z",
  value: 0.57,
  ruleName: "357 — T-801",
  ruleExpression: "value > 0.5",
  metadata: { basis: "Operating limit", remediation: "Check valve" },
};

const sampleItem: ModeBExceedanceItem = {
  externalId: "ts-1",
  name: "SITE_A.L4.CO.FN8AF309",
  exceedanceCount: 2,
  exceedances: [samplePoint, { ...samplePoint, timestamp: "2024-08-01T12:00:00.000Z" }],
};

describe("timeseriesExceedanceOutput", () => {
  it("formatModeBExceedanceItem preserves full list when summaryOnly is false", () => {
    const out = formatModeBExceedanceItem(sampleItem, false);
    expect(out.exceedances).toHaveLength(2);
    expect(out).not.toHaveProperty("firstExceedance");
  });

  it("formatModeBExceedanceItem compacts to first/last when summaryOnly is true", () => {
    const out = formatModeBExceedanceItem(sampleItem, true);
    expect(out.exceedances).toBeUndefined();
    expect(out.firstExceedance?.timestamp).toBe("2024-07-03T18:00:00.000Z");
    expect(out.lastExceedance?.timestamp).toBe("2024-08-01T12:00:00.000Z");
    expect(out.ruleExpression).toBe("value > 0.5");
    expect(out.basis).toBe("Operating limit");
    expect(out.remediation).toBe("Check valve");
  });

  it("formatModeBExceedanceItem leaves noRuleGroups items unchanged", () => {
    const noRules: ModeBExceedanceItem = {
      externalId: "ts-2",
      name: "TAG.NO.RULES",
      noRuleGroups: true,
      exceedanceCount: 0,
      exceedances: [],
    };
    const out = formatModeBExceedanceItem(noRules, true);
    expect(out.noRuleGroups).toBe(true);
    expect(out.exceedances).toEqual([]);
  });

  it("countModeBItemsWithExceedances excludes noRuleGroups and zero-count items", () => {
    const count = countModeBItemsWithExceedances([
      sampleItem,
      { externalId: "x", name: "y", exceedanceCount: 0, exceedances: [] },
      {
        externalId: "z",
        name: "z",
        noRuleGroups: true,
        exceedanceCount: 0,
        exceedances: [],
      },
    ]);
    expect(count).toBe(1);
  });

  it("formatModeBExceedanceItem returns null first/last when exceedance count is zero", () => {
    const empty: ModeBExceedanceItem = {
      externalId: "ts-empty",
      name: "TAG.EMPTY",
      exceedanceCount: 0,
      exceedances: [],
    };
    const out = formatModeBExceedanceItem(empty, true);
    expect(out.firstExceedance).toBeNull();
    expect(out.lastExceedance).toBeNull();
    expect(out.ruleExpression).toBeNull();
    expect(out.basis).toBeNull();
    expect(out.remediation).toBeNull();
  });

  it("formatModeBExceedanceItem handles undefined exceedances array in summary mode", () => {
    const item = {
      externalId: "ts-null",
      name: "TAG.NULL",
      exceedanceCount: 0,
    } as ModeBExceedanceItem;
    const out = formatModeBExceedanceItem(item, true);
    expect(out.exceedances).toBeUndefined();
    expect(out.firstExceedance).toBeNull();
  });

  it("formatModeBExceedanceItem preserves exceedancesTruncated in summary output", () => {
    const out = formatModeBExceedanceItem({ ...sampleItem, exceedancesTruncated: true }, true);
    expect(out.exceedancesTruncated).toBe(true);
  });

  it("countModeBItemsWithExceedances treats undefined exceedanceCount as zero", () => {
    expect(countModeBItemsWithExceedances([{ exceedanceCount: undefined }])).toBe(0);
  });
});
