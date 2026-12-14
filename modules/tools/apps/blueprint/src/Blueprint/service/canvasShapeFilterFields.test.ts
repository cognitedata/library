import { describe, expect, it } from "vitest";
import {
  mergeTier1IntoOrnateAttrs,
  resolveTier1FilterColumns,
  tier1ColumnsFromAttrs,
  tier1NeedsBackfill,
  tier1PropertiesForUpsert,
} from "./canvasShapeFilterFields";

describe("canvasShapeFilterFields", () => {
  it("tier1ColumnsFromAttrs maps name to attrsName column", () => {
    expect(
      tier1ColumnsFromAttrs({
        coreAssetExternalId: "  a1 ",
        coreTimeseriesExternalId: "ts1",
        name: "drawing",
      })
    ).toEqual({
      coreAssetExternalId: "a1",
      coreTimeseriesExternalId: "ts1",
      attrsName: "drawing",
    });
  });

  it("resolveTier1FilterColumns prefers columns over shapeConfig", () => {
    expect(
      resolveTier1FilterColumns({
        coreAssetExternalId: "from-column",
        shapeConfig: {
          attrs: { coreAssetExternalId: "from-json", name: "FILE_URL" },
        },
      })
    ).toEqual({
      coreAssetExternalId: "from-column",
      coreTimeseriesExternalId: undefined,
      attrsName: "FILE_URL",
    });
  });

  it("resolveTier1FilterColumns falls back to shapeConfig.attrs", () => {
    expect(
      resolveTier1FilterColumns({
        shapeConfig: {
          attrs: { coreAssetExternalId: "a2", name: "drawing" },
        },
      })
    ).toEqual({
      coreAssetExternalId: "a2",
      coreTimeseriesExternalId: undefined,
      attrsName: "drawing",
    });
  });

  it("tier1PropertiesForUpsert clears null when absent", () => {
    expect(tier1PropertiesForUpsert({ coreAssetExternalId: "a1" })).toEqual({
      coreAssetExternalId: "a1",
      coreTimeseriesExternalId: null,
      attrsName: null,
    });
  });

  it("tier1NeedsBackfill detects column vs json mismatch", () => {
    const resolved = { coreAssetExternalId: "a1", attrsName: "drawing" };
    expect(
      tier1NeedsBackfill(
        {
          externalId: "s1",
          space: "sp",
          shapeType: "RECT",
          x: 0,
          y: 0,
          shapeConfig: { attrs: { coreAssetExternalId: "a1", name: "drawing" } },
        },
        resolved
      )
    ).toBe(true);
    expect(
      tier1NeedsBackfill(
        {
          externalId: "s1",
          space: "sp",
          shapeType: "RECT",
          x: 0,
          y: 0,
          coreAssetExternalId: "a1",
          attrsName: "drawing",
        },
        resolved
      )
    ).toBe(false);
  });

  it("mergeTier1IntoOrnateAttrs rehydrates from columns", () => {
    const attrs = mergeTier1IntoOrnateAttrs(
      { type: "RECT", x: 1 },
      {
        coreAssetExternalId: "site:asset:1",
        attrsName: "drawing",
        shapeConfig: {},
      }
    );
    expect(attrs).toMatchObject({
      type: "RECT",
      x: 1,
      coreAssetExternalId: "site:asset:1",
      name: "drawing",
    });
  });
});
