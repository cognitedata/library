import { describe, expect, it } from "vitest";
import {
  clearBlueprintNetworkFetchMeta,
  clearBlueprintNetworkTsCount,
  latestBlueprintNetworkFlatShapeCount,
  latestBlueprintNetworkTsCount,
  recordBlueprintNetworkShapeCounts,
  recordBlueprintNetworkShapeCountsFromOrnate,
  recordBlueprintNetworkTsCount,
} from "./blueprintNetworkFetchMeta";

describe("blueprintNetworkFetchMeta", () => {
  const blueprintId = "bp-meta-test";

  it("records and reads ts and flat shape counts", () => {
    recordBlueprintNetworkShapeCounts(blueprintId, { tsCount: 3, flatShapeCount: 7 });
    expect(latestBlueprintNetworkTsCount(blueprintId)).toBe(3);
    expect(latestBlueprintNetworkFlatShapeCount(blueprintId)).toBe(7);
  });

  it("derives counts from ornate export tree", () => {
    recordBlueprintNetworkShapeCountsFromOrnate(blueprintId, [
      {
        attrs: { coreTimeseriesExternalId: "ts-1" },
        children: [
          { attrs: { coreTimeseriesExternalId: "ts-1" } },
          { attrs: { coreTimeseriesExternalId: "ts-2" } },
        ],
      },
      { attrs: {} },
    ] as never);

    expect(latestBlueprintNetworkTsCount(blueprintId)).toBe(2);
    expect(latestBlueprintNetworkFlatShapeCount(blueprintId)).toBe(4);
  });

  it("recordBlueprintNetworkTsCount preserves prior flat count", () => {
    recordBlueprintNetworkShapeCounts(blueprintId, { tsCount: 1, flatShapeCount: 5 });
    recordBlueprintNetworkTsCount(blueprintId, 9);
    expect(latestBlueprintNetworkTsCount(blueprintId)).toBe(9);
    expect(latestBlueprintNetworkFlatShapeCount(blueprintId)).toBe(5);
  });

  it("clearBlueprintNetworkFetchMeta removes stored counts", () => {
    recordBlueprintNetworkShapeCounts(blueprintId, { tsCount: 2, flatShapeCount: 4 });
    clearBlueprintNetworkFetchMeta(blueprintId);
    expect(latestBlueprintNetworkTsCount(blueprintId)).toBeUndefined();
    expect(latestBlueprintNetworkFlatShapeCount(blueprintId)).toBeUndefined();
  });

  it("clearBlueprintNetworkTsCount alias clears meta", () => {
    recordBlueprintNetworkShapeCounts(blueprintId, { tsCount: 1, flatShapeCount: 1 });
    clearBlueprintNetworkTsCount(blueprintId);
    expect(latestBlueprintNetworkTsCount(blueprintId)).toBeUndefined();
  });

  it("recordBlueprintNetworkShapeCountsFromOrnate handles undefined ornate shapes", () => {
    recordBlueprintNetworkShapeCountsFromOrnate(blueprintId, undefined);
    expect(latestBlueprintNetworkTsCount(blueprintId)).toBe(0);
    expect(latestBlueprintNetworkFlatShapeCount(blueprintId)).toBe(0);
  });

  it("recordBlueprintNetworkTsCount defaults flatShapeCount to 0 for unknown blueprint", () => {
    const freshId = `bp-meta-fresh-${Math.random().toString(36).slice(2)}`;
    recordBlueprintNetworkTsCount(freshId, 7);
    expect(latestBlueprintNetworkTsCount(freshId)).toBe(7);
    expect(latestBlueprintNetworkFlatShapeCount(freshId)).toBe(0);
  });
});
