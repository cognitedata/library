import { createMockOrnateViewer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { describe, expect, it, vi } from "vitest";
import {
  collectCanvasAssetShapes,
  isFileURLAttrsForAnnotations,
  ornateAttrsToAnnotationFileURLConfig,
  runPooled,
  warnIfShapesMissingTypeAfterLoad,
} from "./blueprintPage.utils";

describe("isFileURLAttrsForAnnotations", () => {
  it("returns false when type is not FILE_URL", () => {
    expect(isFileURLAttrsForAnnotations({ type: "RECT", id: "a" })).toBe(false);
  });

  it("returns false when id is not a string", () => {
    expect(
      isFileURLAttrsForAnnotations({
        type: "FILE_URL",
        id: 1,
        fileReference: { space: "s", externalId: "e" },
      })
    ).toBe(false);
  });

  it("returns false when fileReference is missing or invalid", () => {
    expect(isFileURLAttrsForAnnotations({ type: "FILE_URL", id: "a", fileReference: null })).toBe(
      false
    );
    expect(
      isFileURLAttrsForAnnotations({
        type: "FILE_URL",
        id: "a",
        fileReference: { space: 1, externalId: "e" },
      })
    ).toBe(false);
    expect(
      isFileURLAttrsForAnnotations({
        type: "FILE_URL",
        id: "a",
        fileReference: { space: "s", externalId: undefined },
      })
    ).toBe(false);
  });

  it("returns true for valid FILE_URL attrs", () => {
    expect(
      isFileURLAttrsForAnnotations({
        type: "FILE_URL",
        id: "shape-1",
        fileReference: { space: "sp", externalId: "file-1" },
      })
    ).toBe(true);
  });
});

describe("ornateAttrsToAnnotationFileURLConfig", () => {
  it("returns null for invalid attrs", () => {
    expect(ornateAttrsToAnnotationFileURLConfig({ type: "RECT" })).toBeNull();
  });

  it("returns OrnateFileURLConfig for valid attrs", async () => {
    const config = ornateAttrsToAnnotationFileURLConfig({
      type: "FILE_URL",
      id: "shape-1",
      fileReference: { space: "sp", externalId: "file-1" },
    });
    expect(config).toMatchObject({
      id: "shape-1",
      type: "FILE_URL",
      fileReference: { space: "sp", externalId: "file-1" },
    });
    await expect(config!.getURLFunc(config!)).resolves.toBe("");
  });
});

describe("runPooled", () => {
  it("returns empty array for no items", async () => {
    await expect(runPooled([], 2, async () => 1)).resolves.toEqual([]);
  });

  it("runs all items with concurrency limit", async () => {
    const task = vi.fn(async (n: number) => n * 2);
    const result = await runPooled([1, 2, 3, 4], 2, task);
    expect(result).toEqual([2, 4, 6, 8]);
    expect(task).toHaveBeenCalledTimes(4);
  });

  it("clamps concurrency to at least 1", async () => {
    const result = await runPooled([1], 0, async (n) => n);
    expect(result).toEqual([1]);
  });
});

describe("collectCanvasAssetShapes", () => {
  it("returns empty array for undefined source", () => {
    expect(collectCanvasAssetShapes(undefined)).toEqual([]);
  });

  it("dedupes assets by externalId and skips shapes without id", () => {
    const shapes = [
      {
        attrs: {
          id: "s1",
          coreAssetExternalId: "asset-a",
          coreAssetSpace: "sp",
          coreAssetName: "Pump",
        },
      },
      {
        attrs: {
          id: "s2",
          coreAssetExternalId: "asset-a",
          coreAssetName: "Pump duplicate",
        },
      },
      { attrs: { coreAssetExternalId: "asset-b" } },
      { attrs: { id: "s3" } },
    ];
    expect(collectCanvasAssetShapes(shapes as never)).toEqual([
      {
        shapeId: "s1",
        assetExternalId: "asset-a",
        assetSpace: "sp",
        assetName: "Pump",
      },
    ]);
  });

  it("includes nested export nodes via flattenOrnateExport", () => {
    const shapes = [
      {
        children: [
          {
            attrs: {
              id: "nested-1",
              coreAssetExternalId: "asset-n",
            },
          },
        ],
      },
    ];
    expect(collectCanvasAssetShapes(shapes as never)).toEqual([
      { shapeId: "nested-1", assetExternalId: "asset-n" },
    ]);
  });
});

describe("warnIfShapesMissingTypeAfterLoad", () => {
  it("warns for shapes missing attrs.type except FILE_URL groups", () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { ornate, mainLayer } = createMockOrnateViewer();

    const missingType = new Konva.Rect({ id: "no-type", width: 10, height: 10 });
    const fileGroup = new Konva.Group({ id: "file-g", name: "FILE_URL" });
    const preventSerialize = new Konva.Rect({
      id: "skip",
      width: 10,
      height: 10,
      preventSerialize: true,
    });
    mainLayer.add(missingType);
    mainLayer.add(fileGroup);
    mainLayer.add(preventSerialize);

    warnIfShapesMissingTypeAfterLoad(ornate);

    expect(warnSpy).toHaveBeenCalled();
    warnSpy.mockRestore();
  });

  it("does not warn when all shapes have attrs.type", () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { ornate, mainLayer } = createMockOrnateViewer();

    const typed = new Konva.Rect({ id: "typed", type: "RECT", width: 10, height: 10 });
    mainLayer.add(typed);

    warnIfShapesMissingTypeAfterLoad(ornate);

    expect(warnSpy).not.toHaveBeenCalled();
    warnSpy.mockRestore();
  });
});
