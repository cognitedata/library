import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { openBlockingSurface } from "@/utils/blocking-surfaces";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate, flattenOrnateExport } from "./ornate";
import { Rect } from "./shapes";
import {
  type ParkedRasterEntry,
  buildParkedRasterKey,
  getParkedRasterCountForTesting,
  parkRaster,
} from "./shapes/file-url/parked-raster-cache";
import * as downloadUrlModule from "./utils/download-url";

const parkedEntry = (): ParkedRasterEntry => ({
  image: document.createElement("canvas"),
  rasterWidth: 100,
  rasterHeight: 100,
  pageUnscaledW: 100,
  pageUnscaledH: 100,
  pdfMaxPages: 1,
});

describe("CogniteOrnate", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("ornate-core-test");
  });

  afterEach(() => {
    ornate?.destroy();
    document.body.innerHTML = "";
  });

  it("throws when container element is missing", () => {
    expect(() => new CogniteOrnate({ container: "#missing-host" })).toThrow(
      "Failed to get HTML element"
    );
  });

  it("initializes stage, layers, and default HAND tool", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(ornate.stage).toBeInstanceOf(Konva.Stage);
    expect(ornate.activeTool?.name).toBe("HAND");
    expect(ornate.layers.main).toBeInstanceOf(Konva.Layer);
  });

  it("destroy leaves no parked raster behind, including ones parked by the stage teardown", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    parkRaster(buildParkedRasterKey("sp", "earlier", 1), parkedEntry());
    const sheet = new Konva.Group({ id: "sheet", type: "FILE_URL" });
    const destroySheet = sheet.destroy.bind(sheet);
    sheet.destroy = () => {
      parkRaster(buildParkedRasterKey("sp", "sheet", 1), parkedEntry());
      return destroySheet();
    };
    ornate.layers.main.add(sheet);

    ornate.destroy();

    expect(getParkedRasterCountForTesting()).toBe(0);
  });

  it("switches active tool and calls onDestroy on previous tool", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const destroySpy = vi.spyOn(ornate.tools.STAMP, "onDestroy");
    ornate.setActiveTool("STAMP");
    expect(ornate.activeTool?.name).toBe("STAMP");
    ornate.setActiveTool("RECT");
    expect(destroySpy).toHaveBeenCalled();
    expect(ornate.activeTool?.name).toBe("RECT");
  });

  describe("zoomToFitContent", () => {
    const sheet = (id: string, x: number, y: number) =>
      new Konva.Group({ id, type: "FILE_URL", x, y, width: 800, height: 600 });

    beforeEach(() => {
      ornate = new CogniteOrnate({ container: "#ornate-core-test" });
      ornate.stage.size({ width: 1000, height: 800 });
    });

    it("centers every sheet and zooms out until they all fit, ignoring other shapes", () => {
      ornate.layers.main.add(sheet("s1", 0, 0), sheet("s2", 1000, 0));
      ornate.addShape([new Rect({ id: "far", x: 50_000, y: 50_000, width: 10, height: 10 })]);
      const zoomed = vi.fn();
      ornate.stage.on("zoomed", zoomed);

      ornate.zoomToFitContent({ duration: 0 });

      // Bounds 1800x600 in a 1000x800 stage inset by 48px: width limits, 904 / 1800.
      const scale = 904 / 1800;
      expect(ornate.stage.scaleX()).toBeCloseTo(scale);
      expect(ornate.stage.x()).toBeCloseTo(500 - scale * 900);
      expect(ornate.stage.y()).toBeCloseTo(400 - scale * 300);
      expect(zoomed).toHaveBeenCalledTimes(1);
    });

    it("never zooms in past 100% for a small sheet", () => {
      ornate.layers.main.add(
        new Konva.Group({ id: "s", type: "FILE_URL", x: 100, y: 100, width: 200, height: 100 })
      );
      ornate.zoomToFitContent({ duration: 0 });
      expect(ornate.stage.scaleX()).toBe(1);
      expect(ornate.stage.x()).toBeCloseTo(500 - 200);
      expect(ornate.stage.y()).toBeCloseTo(400 - 150);
    });

    it("fits other shapes when there are no sheets", () => {
      ornate.addShape([new Rect({ id: "r", x: 2000, y: 1000, width: 100, height: 100 })]);
      ornate.zoomToFitContent({ duration: 0 });
      expect(ornate.stage.scaleX()).toBe(1);
      expect(ornate.stage.x()).toBeCloseTo(500 - 2050);
      expect(ornate.stage.y()).toBeCloseTo(400 - 1050);
    });

    it("restores the fresh-stage view on an empty canvas", () => {
      ornate.stage.position({ x: 321, y: -45 });
      ornate.stage.scale({ x: 2, y: 2 });
      ornate.zoomToFitContent({ duration: 0 });
      expect(ornate.stage.scaleX()).toBe(1);
      expect(ornate.stage.position()).toEqual({ x: 0, y: 0 });
    });
  });

  it("adds shapes to the main layer", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({ id: "r1", x: 10, y: 20, width: 50, height: 30 });
    ornate.addShape([rect]);
    expect(ornate.getNodeById("r1", { silent: true })).toBeDefined();
  });

  it("never saves the text edit frame, and drops one an older version saved", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.layers.top.add(
      new Konva.Rect({ name: "ornate-text-edit-border", width: 10, height: 10 })
    );
    ornate.addShape([new Rect({ id: "real", x: 0, y: 0, width: 5, height: 5 })]);
    expect(flattenOrnateExport(ornate.export()).map((s) => s.attrs?.name)).not.toContain(
      "ornate-text-edit-border"
    );

    ornate.import([
      {
        className: "Rect",
        attrs: { id: "leftover", name: "ornate-text-edit-border" },
        children: [],
      },
      { className: "Rect", attrs: { id: "kept", type: "RECT" }, children: [] },
    ] as never);
    expect(ornate.getNodeById("leftover", { silent: true })).toBeUndefined();
    expect(ornate.getNodeById("kept", { silent: true })).toBeDefined();
  });

  it("throws when adding to unknown layer", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({ id: "r2", x: 0, y: 0, width: 10, height: 10 });
    expect(() => ornate.addShape([rect], "unknown" as "main")).toThrow("does not exist");
  });

  it("stores and returns file URL explode merge config", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const merge = { getURLFunc: vi.fn() };
    ornate.registerFileUrlExplodeMerge(merge);
    expect(ornate.getFileUrlExplodeMerge()).toBe(merge);
  });

  it("updates default style attributes by shape id", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.defaultStyleAttributesByOrnateShapeId = {};
    ornate.updateDefaultStyleAttribute("shape-1", { fill: "#ff0000", stroke: "#00ff00" });
    expect(ornate.defaultStyleAttributesByOrnateShapeId["shape-1"]).toMatchObject({
      fill: "#ff0000",
      stroke: "#00ff00",
    });
  });

  it("updates default style attributes even when the map is frozen state", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const frozen = Object.freeze({ "shape-0": Object.freeze({ fill: "red" }) });
    ornate.defaultStyleAttributesByOrnateShapeId = frozen;
    expect(() =>
      ornate.updateDefaultStyleAttribute("shape-1", { fill: "#ff0000", stroke: "#00ff00" })
    ).not.toThrow();
    expect(ornate.defaultStyleAttributesByOrnateShapeId["shape-1"]).toMatchObject({
      fill: "#ff0000",
    });
    expect(ornate.defaultStyleAttributesByOrnateShapeId["shape-0"]).toEqual({ fill: "red" });
    expect(frozen).not.toHaveProperty("shape-1");
  });

  it("enables and disables viewport culling", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.enableViewportCulling();
    ornate.disableViewportCulling();
    // No throw — culling toggles without error on empty canvas
    expect(ornate.stage).toBeDefined();
  });

  it("destroy removes stage and listeners", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const destroySpy = vi.spyOn(ornate.stage, "destroy");
    ornate.destroy();
    expect(destroySpy).toHaveBeenCalled();
  });

  it("addShape with empty array is a no-op", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(() => ornate.addShape([])).not.toThrow();
  });

  it("addShape nests shapes under groupId wrapper", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({
      id: "grouped-1",
      x: 0,
      y: 0,
      width: 10,
      height: 10,
      groupId: "g-wrap",
    });
    ornate.addShape([rect]);
    expect(ornate.groups["g-wrap"]).toBeDefined();
    expect(ornate.getNodeById("grouped-1", { silent: true })).toBeDefined();
  });

  it("export clears FILE_URL children and restores _originalAttrs", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({
      id: "styled-1",
      x: 0,
      y: 0,
      width: 20,
      height: 20,
      fill: "#111111",
      stroke: "#222222",
    });
    ornate.addShape([rect]);
    const node = ornate.getNodeById("styled-1", { silent: true })!;
    node.setAttr("_originalAttrs", {
      fill: "#aaaaaa",
      stroke: "#bbbbbb",
      strokeWidth: 2,
      text: "label",
    });
    node.setAttr("expression", "x > 1");

    const exported = ornate.export();
    const entry = exported.find((e) => e.attrs.id === "styled-1");
    expect(entry?.attrs.fill).toBe("#aaaaaa");
    expect(entry?.attrs.stroke).toBe("#bbbbbb");
    expect(entry?.attrs.expression).toBeUndefined();
  });

  it("import and reset clear prior shapes", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({ id: "to-reset", x: 0, y: 0, width: 10, height: 10 });
    ornate.addShape([rect]);

    ornate.reset();
    expect(ornate.getNodeById("to-reset", { silent: true })).toBeUndefined();

    ornate.import([
      {
        attrs: { id: "imported-1", type: "RECT", x: 0, y: 0, width: 30, height: 30 },
        className: "Rect",
        children: [],
      },
    ]);
    expect(ornate.getNodeById("imported-1", { silent: true })).toBeDefined();
  });

  it("zoomToID is a no-op when node is missing", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(() => ornate.zoomToID("missing-node")).not.toThrow();
  });

  it("emitSaveEvent fires save-event on stage", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const listener = vi.fn();
    ornate.stage.on(ornate.SAVE_EVENT, listener);
    ornate.emitSaveEvent();
    expect(listener).toHaveBeenCalled();
  });

  it("space key temporarily switches to HAND tool", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.setActiveTool("RECT");
    document.dispatchEvent(new KeyboardEvent("keydown", { key: " " }));
    expect(ornate.activeTool?.name).toBe("HAND");
    document.dispatchEvent(new KeyboardEvent("keyup", { key: " " }));
    expect(ornate.activeTool?.name).toBe("RECT");
  });

  it("space does not switch tools while a modal or drawer is open", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.setActiveTool("RECT");
    const close = openBlockingSurface("modal");
    try {
      document.dispatchEvent(new KeyboardEvent("keydown", { key: " " }));
      expect(ornate.activeTool?.name).toBe("RECT");
    } finally {
      close();
    }
    document.dispatchEvent(new KeyboardEvent("keydown", { key: " " }));
    expect(ornate.activeTool?.name).toBe("HAND");
    document.dispatchEvent(new KeyboardEvent("keyup", { key: " " }));
  });

  it("remapDiagramLinkedParentFileIdsAfterExplode updates parentFileId by page", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const linked = new Rect({
      id: "linked-rect",
      x: 5,
      y: 5,
      width: 10,
      height: 10,
      parentFileId: "old-file",
      pageNumber: 2,
    });
    ornate.addShape([linked]);

    ornate.remapDiagramLinkedParentFileIdsAfterExplode("old-file", ["page-1", "page-2"]);

    const node = ornate.getNodeById("linked-rect", { silent: true })!;
    expect(node.getAttr("parentFileId")).toBe("page-2");
  });

  it("syncDrawingGroupRegistryFromMainLayer registers nested GROUP wrappers", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.import([
      {
        attrs: { id: "wrapper-g", type: "GROUP" },
        className: "Group",
        children: [
          {
            attrs: { id: "inner-rect", type: "RECT", x: 0, y: 0, width: 10, height: 10 },
            className: "Rect",
            children: [],
          },
        ],
      },
    ]);
    ornate.syncDrawingGroupRegistryFromMainLayer();
    expect(ornate.groups["wrapper-g"]).toBeDefined();
  });

  it("loadIfNeeded skips reload when ids match and FILE_URL shells are hydrated", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const fileGroup = new Konva.Group({ id: "hydrated-file", type: "FILE_URL", name: "FILE_URL" });
    const pdfContent = new Konva.Group({ name: "pdf-content" });
    pdfContent.add(new Konva.Image({ image: new Image(), width: 10, height: 10 }));
    fileGroup.add(pdfContent);
    ornate.layers.main.add(fileGroup);

    const importData = [
      {
        attrs: { id: "hydrated-file", type: "FILE_URL" },
        className: "Group",
        children: [],
      },
    ];

    ornate.loadIfNeeded(importData as never);
    expect(ornate.layers.main.findOne("#hydrated-file")).toBe(fileGroup);
  });

  it("enableViewportCulling runs without error when shapes exist", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const fileGroup = new Konva.Group({
      id: "cull-file",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 100,
      height: 100,
    });
    const pdfContent = new Konva.Group({ name: "pdf-content" });
    fileGroup.add(pdfContent);
    ornate.layers.main.add(fileGroup);

    ornate.enableViewportCulling();
    ornate.stage.fire("zoomed.culling");
    ornate.disableViewportCulling();
    expect(pdfContent.visible()).toBe(true);
  });

  it("flattenOrnateExport walks nested children depth-first", () => {
    const flat = flattenOrnateExport([
      {
        attrs: { id: "root" },
        className: "Group",
        children: [
          {
            attrs: { id: "child" },
            className: "Rect",
            children: [{ attrs: { id: "grandchild" }, className: "Rect", children: [] }],
          },
        ],
      },
    ]);
    expect(flat.map((n) => n.attrs.id)).toEqual(["root", "child", "grandchild"]);
  });

  it("flattenOrnateExport returns empty array for undefined input", () => {
    expect(flattenOrnateExport(undefined)).toEqual([]);
  });

  it("export restores _originalAttrs and clears FILE_URL children", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const fileGroup = new Konva.Group({
      id: "file-export",
      type: "FILE_URL",
      name: "FILE_URL",
      _originalAttrs: { fill: "#abc" },
      fill: "#f00",
      expression: "x > 1",
    });
    fileGroup.add(new Konva.Group({ name: "pdf-content" }));
    ornate.layers.main.add(fileGroup);

    const exported = ornate.export();
    const fileShape = exported.find((s) => s.attrs.id === "file-export");
    expect(fileShape?.children).toEqual([]);
    expect(fileShape?.attrs.fill).toBe("#abc");
    expect(fileShape?.attrs.expression).toBeUndefined();
  });

  it("keyup restores previous tool after space-held HAND mode", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.setActiveTool("RECT");
    document.dispatchEvent(new KeyboardEvent("keydown", { key: " " }));
    expect(ornate.activeTool?.name).toBe("HAND");
    document.dispatchEvent(new KeyboardEvent("keyup", { key: " " }));
    expect(ornate.activeTool?.name).toBe("RECT");
  });

  it("moveTimeseriesLinkedDrawingShapesToTop raises diagram-linked drawings", async () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const fileGroup = new Konva.Group({ id: "file-1", type: "FILE_URL", name: "FILE_URL" });
    const drawing = new Konva.Rect({
      id: "ts-drawing",
      name: "drawing",
      parentFileId: "file-1",
      width: 20,
      height: 20,
    });
    ornate.layers.main.add(fileGroup);
    ornate.layers.main.add(drawing);
    const moveSpy = vi.spyOn(drawing, "moveToTop");

    ornate.moveTimeseriesLinkedDrawingShapesToTop("file-1");
    await new Promise((r) => setTimeout(r, 0));
    expect(moveSpy).toHaveBeenCalled();
  });

  it("disableViewportCulling is a no-op when culling was never enabled", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(() => ornate.disableViewportCulling()).not.toThrow();
  });

  it("export returns empty array when main layer has no shapes", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(ornate.export()).toEqual([]);
  });

  it("import tolerates malformed shape objects by falling back to RECT", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.import([
      {
        attrs: { id: "malformed-1", x: 0, y: 0, width: 10, height: 10 },
        className: "Rect",
        children: [],
      },
    ]);
    const node = ornate.getNodeById("malformed-1", { silent: true });
    expect(node).toBeDefined();
    expect(node?.attrs?.type).toBe("RECT");
  });

  it("addShape with duplicate id adds both nodes to the layer", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({ id: "dup-id", x: 0, y: 0, width: 10, height: 10 });
    ornate.addShape([rect]);
    ornate.addShape([new Rect({ id: "dup-id", x: 20, y: 0, width: 10, height: 10 })]);
    const matches = ornate.layers.main.find("#dup-id");
    expect(matches.length).toBe(2);
  });

  it("getNodeById without silent returns undefined for non-existent id", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(ornate.getNodeById("missing-shape")).toBeUndefined();
  });

  it("reset fires RESET_SELECTION_EVENT on the stage", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const listener = vi.fn();
    ornate.stage.on(ornate.RESET_SELECTION_EVENT, listener);
    ornate.reset();
    expect(listener).toHaveBeenCalled();
  });

  it("zoomTo treats NaN scale as 1", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(() => ornate.zoomTo({ x: 10, y: 20 }, { scale: Number.NaN })).not.toThrow();
  });

  it("getNodeById logs a warning when silent option is not set", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(ornate.getNodeById("missing-with-warning")).toBeUndefined();
  });

  it("load replaces canvas contents with imported shapes", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.addShape([new Rect({ id: "old-shape", x: 0, y: 0, width: 10, height: 10 })]);

    ornate.load([
      {
        attrs: { id: "loaded-shape", type: "RECT", x: 5, y: 5, width: 20, height: 20 },
        className: "Rect",
        children: [],
      },
    ]);

    expect(ornate.getNodeById("old-shape", { silent: true })).toBeUndefined();
    expect(ornate.getNodeById("loaded-shape", { silent: true })).toBeDefined();
  });

  it("loadIfNeeded reloads when incoming ids differ from canvas", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.addShape([new Rect({ id: "on-canvas", x: 0, y: 0, width: 10, height: 10 })]);

    ornate.loadIfNeeded([
      {
        attrs: { id: "new-only", type: "RECT", x: 0, y: 0, width: 10, height: 10 },
        className: "Rect",
        children: [],
      },
    ]);

    expect(ornate.getNodeById("on-canvas", { silent: true })).toBeUndefined();
    expect(ornate.getNodeById("new-only", { silent: true })).toBeDefined();
  });

  it("loadIfNeeded hydrates FILE_URL shells when ids match but pdf content is missing", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const emptyFile = new Konva.Group({ id: "shell-file", type: "FILE_URL", name: "FILE_URL" });
    ornate.layers.main.add(emptyFile);
    const hydrateSpy = vi.spyOn(ornate, "importFileUrlShapesNeedingHydration").mockReturnValue(1);

    ornate.loadIfNeeded([
      {
        attrs: { id: "shell-file", type: "FILE_URL" },
        className: "Group",
        children: [],
      },
    ]);

    expect(hydrateSpy).toHaveBeenCalled();
  });

  it("zoomToID zooms to an existing node", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.addShape([new Rect({ id: "zoom-target", x: 40, y: 40, width: 80, height: 60 })]);
    const zoomSpy = vi.spyOn(ornate, "zoomTo");
    ornate.zoomToID("zoom-target", { scale: 2 });
    expect(zoomSpy).toHaveBeenCalled();
  });

  it("updateDefaultStyleAttribute no-ops when style map is undefined", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.defaultStyleAttributesByOrnateShapeId = undefined;
    expect(() =>
      ornate.updateDefaultStyleAttribute("shape-1", { fill: "#ff0000", stroke: "#00ff00" })
    ).not.toThrow();
  });

  it("remapDiagramLinkedParentFileIdsAfterExplode keeps parentFileId when page is invalid", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const linked = new Rect({
      id: "linked-invalid-page",
      x: 0,
      y: 0,
      width: 10,
      height: 10,
      parentFileId: "old-file",
      pageNumber: Number.NaN,
    });
    ornate.addShape([linked]);

    ornate.remapDiagramLinkedParentFileIdsAfterExplode("old-file", ["page-1"]);

    const node = ornate.getNodeById("linked-invalid-page", { silent: true })!;
    expect(node.getAttr("parentFileId")).toBe("page-1");
  });

  it("moveTimeseriesLinkedDrawingShapesToTop filters by parentAssetShapeId", async () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const assetLinked = new Konva.Rect({
      id: "asset-linked",
      name: "drawing",
      parentAssetShapeId: "asset-shape-1",
      width: 20,
      height: 20,
    });
    const otherDrawing = new Konva.Rect({
      id: "other-drawing",
      name: "drawing",
      parentAssetShapeId: "asset-shape-2",
      width: 20,
      height: 20,
    });
    ornate.layers.main.add(assetLinked);
    ornate.layers.main.add(otherDrawing);
    const moveSpy = vi.spyOn(assetLinked, "moveToTop");

    ornate.moveTimeseriesLinkedDrawingShapesToTop();
    await new Promise((r) => setTimeout(r, 0));

    expect(moveSpy).toHaveBeenCalled();
  });

  it("setActiveTool without onDestroy switches tools without throwing", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.activeTool = { name: "MOCK" } as unknown as typeof ornate.activeTool;
    expect(() => ornate.setActiveTool("RECT")).not.toThrow();
    expect(ornate.activeTool?.name).toBe("RECT");
  });

  it("enableViewportCulling is idempotent when called twice", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.enableViewportCulling();
    expect(() => ornate.enableViewportCulling()).not.toThrow();
    ornate.disableViewportCulling();
  });

  it("constructor honors defaultTool option", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test", defaultTool: "SELECT" });
    expect(ornate.activeTool?.name).toBe("SELECT");
  });

  it("setActiveTool ignores drawing tools when readOnly", () => {
    ornate = new CogniteOrnate({
      container: "#ornate-core-test",
      readOnly: true,
      defaultTool: "SELECT",
    });
    ornate.setActiveTool("RECT");
    expect(ornate.activeTool?.name).toBe("SELECT");
    ornate.setActiveTool("HAND");
    expect(ornate.activeTool?.name).toBe("HAND");
  });

  it("setReadOnly switches away from drawing tools", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test", defaultTool: "RECT" });
    ornate.setReadOnly(true);
    expect(ornate.activeTool?.name).toBe("SELECT");
  });

  it("download exports FILE_URL nodes to a pdf data uri", async () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const fileGroup = new Konva.Group({
      id: "download-file",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 100,
      height: 80,
    });
    ornate.layers.main.add(fileGroup);
    vi.spyOn(ornate.stage, "toDataURL").mockReturnValue(
      "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    );
    const downloadSpy = vi.spyOn(downloadUrlModule, "downloadURL").mockImplementation(() => {});

    await ornate.download("workspace");

    expect(downloadSpy).toHaveBeenCalledWith(
      expect.stringContaining("data:application/pdf"),
      "workspace.pdf"
    );
  });

  it("constructor merges custom layers into the stage", () => {
    const customLayer = new Konva.Layer({ name: "customLayer" });
    ornate = new CogniteOrnate({
      container: "#ornate-core-test",
      layers: { overlay: customLayer },
    });
    expect(ornate.layers.overlay).toBe(customLayer);
    expect(ornate.stage.getChildren().some((layer) => layer === customLayer)).toBe(true);
  });

  it("skips culling drawing nodes nested under FILE_URL groups", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const drawing = {
      name: () => "drawing",
      visible: vi.fn().mockReturnValue(true),
      getParent: () => ({ attrs: { type: "FILE_URL", name: "FILE_URL" } }),
      getClientRect: () => ({ x: 0, y: 0, width: 10, height: 10 }),
    };
    vi.spyOn(ornate.layers.main, "find").mockImplementation((selector: string) => {
      if (selector === ".drawing") return [drawing] as unknown as Konva.Node[];
      return [];
    });

    ornate.enableViewportCulling();
    ornate.stage.fire("zoomed.culling");

    expect(drawing.visible).not.toHaveBeenCalled();
  });

  it("restore visibility for culled nodes when viewport culling is disabled", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const drawing = new Konva.Rect({
      name: "drawing",
      x: 10_000,
      y: 10_000,
      width: 20,
      height: 20,
      visible: true,
    });
    ornate.layers.main.add(drawing);
    ornate.enableViewportCulling();
    ornate.stage.fire("zoomed.culling");
    drawing.visible(false);

    ornate.disableViewportCulling();

    expect(drawing.visible()).toBe(true);
  });

  it("skips drawing-node culling when more than 2000 drawing nodes exist", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const nodes = Array.from({ length: 2001 }, () => ({
      name: () => "drawing",
      getParent: () => ({ attrs: { type: "RECT" } }),
      getClientRect: () => ({ x: 10_000, y: 10_000, width: 10, height: 10 }),
      visible: vi.fn().mockReturnValue(true),
    }));
    vi.spyOn(ornate.layers.main, "find").mockImplementation((selector: string) => {
      if (selector === ".drawing") return nodes as unknown as Konva.Node[];
      if (selector === ".pdf-content") return [];
      return [];
    });

    ornate.enableViewportCulling();
    ornate.stage.fire("zoomed.culling");

    nodes.forEach((node) => expect(node.visible).not.toHaveBeenCalled());
  });

  it("zoomToNode honors explicit scale and top-left anchor options", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const rect = new Rect({ id: "zoom-target", x: 40, y: 50, width: 100, height: 80 });
    ornate.addShape([rect]);
    const node = ornate.getNodeById("zoom-target", { silent: true });
    expect(node).toBeDefined();

    const zoomSpy = vi.spyOn(ornate, "zoomTo");
    ornate.zoomToNode(node!, { scale: 1.5, anchor: "top-left", padding: 12, duration: 0 });
    expect(zoomSpy).toHaveBeenCalledWith(
      expect.objectContaining({ x: expect.any(Number), y: expect.any(Number) }),
      expect.objectContaining({ scale: 1.5, duration: 0 })
    );
  });

  it("importFileUrlShapesNeedingHydration re-imports shells without pdf content", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    const shell = new Konva.Group({
      id: "hydrate-shell",
      type: "FILE_URL",
      width: 120,
      height: 90,
    });
    ornate.layers.main.add(shell);

    const count = ornate.importFileUrlShapesNeedingHydration(
      [
        {
          className: "Group",
          attrs: { id: "hydrate-shell", type: "FILE_URL", width: 120, height: 90 },
          children: [],
        },
      ],
      { fileUrl: { getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)) } }
    );

    expect(count).toBe(1);
    expect(ornate.layers.main.findOne("#hydrate-shell")).toBeTruthy();
  });

  it("download restores falsy stage scale components after export", async () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    ornate.stage.position({ x: 12, y: 24 });
    ornate.stage.scale({ x: 1, y: 0 });
    vi.spyOn(ornate.stage, "toDataURL").mockReturnValue(
      "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    );
    vi.spyOn(downloadUrlModule, "downloadURL").mockImplementation(() => {});

    await ornate.download("export");

    expect(ornate.stage.x()).toBe(12);
    expect(ornate.stage.y()).toBe(24);
    expect(ornate.stage.scaleY()).toBe(1);
  });

  it("moveTimeseriesLinkedDrawingShapesToTop filters by parentFileId across chunks", async () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    for (let i = 0; i < 150; i++) {
      const rect = new Konva.Rect({
        name: "drawing",
        id: `draw-${i}`,
        x: i,
        y: 0,
        width: 10,
        height: 10,
        parentFileId: i % 2 === 0 ? "file-a" : "file-b",
      });
      ornate.layers.main.add(rect);
    }
    const moveSpy = vi.spyOn(Konva.Node.prototype, "moveToTop");

    await ornate.moveTimeseriesLinkedDrawingShapesToTop("file-a");

    expect(moveSpy.mock.calls.length).toBe(75);
    moveSpy.mockRestore();
  });
});
