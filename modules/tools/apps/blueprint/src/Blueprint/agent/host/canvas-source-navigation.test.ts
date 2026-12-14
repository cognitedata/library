import type { OrnateShapeObject } from "@/ornate/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes/types";
import { describe, expect, it } from "vitest";

import {
  findCanvasShapeIdForExternalId,
  timeseriesExternalIdsMatch,
} from "./canvas-source-navigation";

function shape(attrs: OrnateShapeConfig): OrnateShapeObject {
  return { className: "Rect", attrs, children: [] };
}

describe("timeseriesExternalIdsMatch", () => {
  it("returns false when candidate is missing or shape id is empty", () => {
    expect(timeseriesExternalIdsMatch("", "ts-1")).toBe(false);
    expect(timeseriesExternalIdsMatch("ts-1", undefined)).toBe(false);
    expect(timeseriesExternalIdsMatch("ts-1", "")).toBe(false);
  });

  it("matches exact external ids", () => {
    expect(timeseriesExternalIdsMatch("cdf_cdm/ts-1", "cdf_cdm/ts-1")).toBe(true);
  });

  it("matches bare suffix when full paths differ only by prefix", () => {
    expect(timeseriesExternalIdsMatch("cdf_cdm/ts-1", "other/ts-1")).toBe(true);
    expect(timeseriesExternalIdsMatch("ts-1", "cdf_cdm/ts-1")).toBe(true);
  });

  it("returns false when bare suffixes differ", () => {
    expect(timeseriesExternalIdsMatch("cdf_cdm/ts-1", "cdf_cdm/ts-2")).toBe(false);
  });
});

describe("findCanvasShapeIdForExternalId", () => {
  const shapes = [
    shape({ id: "asset-shape", coreAssetExternalId: "asset-1" }),
    shape({ id: "ts-shape", coreTimeseriesExternalId: "cdf_cdm/ts-9" }),
    shape({ id: "file-url", type: "FILE_URL", coreAssetExternalId: "asset-1" }),
  ];

  it("returns undefined for blank external id", () => {
    expect(findCanvasShapeIdForExternalId(shapes, "  ", "any")).toBeUndefined();
  });

  it("finds asset shapes in asset and any modes", () => {
    expect(findCanvasShapeIdForExternalId(shapes, "asset-1", "asset")).toBe("asset-shape");
    expect(findCanvasShapeIdForExternalId(shapes, "asset-1", "any")).toBe("asset-shape");
  });

  it("skips FILE_URL shapes", () => {
    expect(findCanvasShapeIdForExternalId(shapes, "asset-1", "any")).toBe("asset-shape");
  });

  it("finds timeseries shapes with suffix matching in timeseries and any modes", () => {
    expect(findCanvasShapeIdForExternalId(shapes, "ts-9", "timeseries")).toBe("ts-shape");
    expect(findCanvasShapeIdForExternalId(shapes, "cdf_cdm/ts-9", "any")).toBe("ts-shape");
  });

  it("returns undefined when no shape matches the requested mode", () => {
    expect(findCanvasShapeIdForExternalId(shapes, "asset-1", "timeseries")).toBeUndefined();
    expect(findCanvasShapeIdForExternalId(shapes, "ts-9", "asset")).toBeUndefined();
    expect(findCanvasShapeIdForExternalId(shapes, "missing", "any")).toBeUndefined();
  });
});
