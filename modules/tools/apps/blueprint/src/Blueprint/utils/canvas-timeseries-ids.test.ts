import { describe, expect, it } from "vitest";

import {
  collectCanvasTsChipExternalIds,
  collectCanvasTsExternalIds,
  collectCanvasTsTags,
  normalizeTsExternalId,
} from "./canvas-timeseries-ids";

describe("canvas-timeseries-ids", () => {
  const linkedShape = {
    attrs: {
      id: "drawn-1",
      coreTimeseriesExternalId: "LINKED-1",
      coreTimeseriesName: "Linked one",
      manualLink: "timeseries",
    },
  };
  const chip = {
    attrs: { id: "chip-1", coreTimeseriesExternalId: "CHIP-1", coreTimeseriesName: "Chip one" },
  };

  it("chip finders ignore shapes linked to a time series; the guard count still sees them", () => {
    const source = [chip, linkedShape, { children: [linkedShape] }] as never;
    expect(collectCanvasTsChipExternalIds(source)).toEqual(new Set(["CHIP-1"]));
    expect(collectCanvasTsTags(source)).toEqual(new Set(["Chip one", "CHIP-1"]));
    // Save and load guards compare these counts on both sides, so they stay inclusive.
    expect(collectCanvasTsExternalIds(source)).toEqual(new Set(["CHIP-1", "LINKED-1"]));
  });

  it("collectCanvasTsExternalIds gathers trimmed ids from export tree", () => {
    const ids = collectCanvasTsExternalIds([
      { attrs: { id: "ts-1", coreTimeseriesExternalId: " PI-101 " } },
      { attrs: { id: "asset-1", coreAssetExternalId: "a-1" } },
      {
        children: [{ attrs: { id: "ts-2", coreTimeseriesExternalId: "TI-202" } }],
      },
    ] as never);
    expect(ids).toEqual(new Set(["PI-101", "TI-202"]));
  });

  it("collectCanvasTsTags gathers display names and external ids", () => {
    const tags = collectCanvasTsTags([
      {
        attrs: {
          id: "ts-1",
          coreTimeseriesExternalId: "copy-SITE_A.L4.CO.FN1",
          coreTimeseriesName: "SITE_A.L4.CO.FN1",
        },
      },
    ] as never);
    expect(tags).toEqual(new Set(["copy-SITE_A.L4.CO.FN1", "SITE_A.L4.CO.FN1"]));
  });

  it("normalizeTsExternalId trims and handles nullish", () => {
    expect(normalizeTsExternalId("  ts-1  ")).toBe("ts-1");
    expect(normalizeTsExternalId(null)).toBe("");
    expect(normalizeTsExternalId(undefined)).toBe("");
  });
});
