import { describe, expect, it, vi } from "vitest";

// Ornate module drags in Konva canvas dependencies; light stub flattens tree nodes in happy-dom.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));

import {
  collectEquipmentAssetExternalIds,
  isCanvasFileOrPdfShape,
  isEquipmentCanvasShape,
  isEquipmentCanvasShapeWithAsset,
  resolveShapeMatchDisplayName,
  summarizeCanvasScope,
} from "./canvasShapeScope";

describe("canvasShapeScope", () => {
  it("treats FILE_URL type and name as file/pdf rows", () => {
    expect(isCanvasFileOrPdfShape({ type: "FILE_URL" })).toBe(true);
    expect(isCanvasFileOrPdfShape({ name: "FILE_URL" })).toBe(true);
    expect(isCanvasFileOrPdfShape({ type: "GROUP", name: "drawing" })).toBe(false);
  });

  it("equipment filter drops FILE_URL and keeps drawing + asset-linked", () => {
    expect(isEquipmentCanvasShape({ attrs: { type: "FILE_URL", coreAssetExternalId: "a1" } })).toBe(
      false
    );
    expect(isEquipmentCanvasShape({ attrs: { name: "drawing" } })).toBe(true);
    expect(isEquipmentCanvasShape({ attrs: { name: "drawing", coreAssetExternalId: "a1" } })).toBe(
      true
    );
    expect(isEquipmentCanvasShape({ attrs: { type: "RECT", coreAssetExternalId: "a2" } })).toBe(
      true
    );
    expect(isEquipmentCanvasShape({ attrs: { type: "RECT" } })).toBe(false);
  });

  it("dedupes equipment asset ids and excludes file rows", () => {
    const ids = collectEquipmentAssetExternalIds([
      { attrs: { coreAssetExternalId: "a1" } },
      { attrs: { coreAssetExternalId: "a1", name: "drawing" } },
      { attrs: { type: "FILE_URL", coreAssetExternalId: "pdf" } },
      { attrs: { name: "drawing" } },
      { attrs: { coreAssetExternalId: "a2" } },
    ]);
    expect(ids).toEqual(["a1", "a2"]);
    expect(isEquipmentCanvasShapeWithAsset({ attrs: { name: "drawing" } })).toBe(false);
  });

  it("summarizeCanvasScope counts shapes vs unique assets", () => {
    const summary = summarizeCanvasScope({
      ornateShapes: [
        { attrs: { id: "1", coreAssetExternalId: "a1" } },
        { attrs: { id: "2", coreAssetExternalId: "a1" } },
        { attrs: { id: "3", type: "FILE_URL" } },
        { attrs: { id: "4", name: "drawing" } },
        { attrs: { id: "5", coreTimeseriesExternalId: "ts1" } },
      ],
    } as never);
    expect(summary.totalShapes).toBe(5);
    expect(summary.equipmentShapeRows).toBe(3);
    expect(summary.equipmentShapesWithAssetId).toBe(2);
    expect(summary.uniqueEquipmentAssetIds).toBe(1);
    expect(summary.timeseriesShapeRows).toBe(1);
    expect(summary.uniqueTimeseriesExternalIds).toBe(1);
  });
});

describe("resolveShapeMatchDisplayName", () => {
  it("prefers coreTimeseriesName over Konva drawing class name", () => {
    expect(
      resolveShapeMatchDisplayName({
        name: "drawing",
        coreTimeseriesExternalId: "PI-30138",
        coreTimeseriesName: "PI-30138",
      })
    ).toBe("PI-30138");
  });

  it("falls back to coreTimeseriesExternalId when coreTimeseriesName is absent", () => {
    expect(
      resolveShapeMatchDisplayName({
        name: "drawing",
        coreTimeseriesExternalId: "PI-30138",
      })
    ).toBe("PI-30138");
  });

  it("prefers coreAssetName for asset shapes", () => {
    expect(
      resolveShapeMatchDisplayName({
        name: "drawing",
        coreAssetExternalId: "Asset Information-NE03-LOC-81269",
        coreAssetName: "103-JAT",
      })
    ).toBe("103-JAT");
  });
});
