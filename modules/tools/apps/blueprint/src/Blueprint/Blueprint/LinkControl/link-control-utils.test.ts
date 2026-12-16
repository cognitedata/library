import type Konva from "konva";
import { describe, expect, it } from "vitest";

import {
  LINK_ELIGIBLE_SHAPE_TYPES,
  cdfResourceFromAttrs,
  isLinkEligibleKonvaNode,
} from "./link-control-utils";

describe("cdfResourceFromAttrs", () => {
  it("returns null for missing attrs", () => {
    expect(cdfResourceFromAttrs(undefined)).toBeNull();
  });

  it("prefers asset over timeseries and file", () => {
    expect(
      cdfResourceFromAttrs({
        coreAssetExternalId: "asset-1",
        coreAssetSpace: "cdf_cdm",
        coreTimeseriesExternalId: "ts-1",
      })
    ).toEqual({ type: "asset", externalId: "asset-1", space: "cdf_cdm" });
  });

  it("returns timeseries without space when blank", () => {
    expect(
      cdfResourceFromAttrs({
        coreTimeseriesExternalId: " ts-1 ",
        coreTimeseriesSpace: "  ",
      })
    ).toEqual({ type: "timeSeries", externalId: "ts-1" });
  });

  it("returns file from fileReference", () => {
    expect(
      cdfResourceFromAttrs({
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      })
    ).toEqual({ type: "file", externalId: "file-1", space: "cdf_cdm" });
  });

  it("returns file from coreFileExternalId when reference missing", () => {
    expect(
      cdfResourceFromAttrs({
        coreFileExternalId: "core-file",
        coreFileSpace: "sp",
      })
    ).toEqual({ type: "file", externalId: "core-file", space: "sp" });
  });

  it("returns null when no linkable ids are present", () => {
    expect(cdfResourceFromAttrs({ type: "RECT" })).toBeNull();
  });
});

describe("isLinkEligibleKonvaNode", () => {
  function node(attrs: Record<string, unknown>): Konva.Node {
    return { attrs } as Konva.Node;
  }

  it("accepts link-eligible shape types", () => {
    for (const type of LINK_ELIGIBLE_SHAPE_TYPES) {
      expect(isLinkEligibleKonvaNode(node({ type }))).toBe(true);
    }
  });

  it("accepts nodes with linked resource attrs even when type is not listed", () => {
    expect(isLinkEligibleKonvaNode(node({ coreAssetExternalId: "a-1" }))).toBe(true);
    expect(isLinkEligibleKonvaNode(node({ coreTimeseriesExternalId: "ts-1" }))).toBe(true);
    expect(isLinkEligibleKonvaNode(node({ coreFileExternalId: "f-1" }))).toBe(true);
  });

  it("accepts text and images, which the Link panel can link", () => {
    expect(isLinkEligibleKonvaNode(node({ type: "TEXT" }))).toBe(true);
    expect(isLinkEligibleKonvaNode(node({ type: "IMAGE" }))).toBe(true);
  });

  it("rejects unlinked nodes with ineligible types", () => {
    expect(isLinkEligibleKonvaNode(node({ type: "GROUP" }))).toBe(false);
    expect(isLinkEligibleKonvaNode(node({}))).toBe(false);
  });
});
