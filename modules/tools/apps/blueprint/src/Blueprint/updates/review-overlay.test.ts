import { checkExportComplete } from "@/Blueprint/utils/export-guard";
import type { CogniteOrnate } from "@/ornate/ornate";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The "after" page loads a PDF; the rasterizer needs canvas/worker, so it is stubbed.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn().mockResolvedValue({
      image: Object.assign(new Image(), { width: 100, height: 100 }),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    }),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { makeBlueprintDefinition } from "@/test-utils/factories";
import { type OverlayBox, REVIEW_OVERLAY_LAYER_NAME, createReviewOverlay } from "./review-overlay";
import { addTestSheet, createTestCanvas, hydrateTestBox } from "./test-fixtures";

const box = (rowId: string, extra: Partial<OverlayBox> = {}): OverlayBox => ({
  rowId,
  kind: "added",
  role: "target",
  rect: { x: 100, y: 100, width: 50, height: 20 },
  ...extra,
});

const overlayLayer = (ornate: CogniteOrnate) =>
  ornate.stage.getLayers().find((layer) => layer.name() === REVIEW_OVERLAY_LAYER_NAME);

describe("review overlay", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("review-overlay-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.clearAllMocks();
  });

  const mouse = (button: number, clientX: number, clientY: number) => ({
    evt: { button, clientX, clientY, preventDefault: vi.fn(), stopPropagation: vi.fn() },
  });
  const click = (clientX: number, clientY: number, button = 0) => {
    ornate.stage.setPointersPositions({ clientX, clientY });
    ornate.stage.fire("mousedown", mouse(button, clientX, clientY));
    ornate.stage.fire("mouseup", mouse(button, clientX, clientY));
  };

  it("draws the boxes on its own layer, and takes the layer off the stage when cleared", () => {
    const overlay = createReviewOverlay(ornate, vi.fn());
    expect(overlayLayer(ornate)).toBeUndefined();

    overlay.setBoxes([
      box("a"),
      box("b", { kind: "assetChanged", label: "P-1 -> P-1A" }),
      box("c", { kind: "moved", role: "current" }),
    ]);

    const layer = overlayLayer(ornate);
    expect(layer?.find(".updates-review-box")).toHaveLength(3);
    expect(
      layer?.find<import("konva").default.Text>(".updates-review-label").map((n) => n.text())
    ).toEqual(["P-1 -> P-1A"]);

    overlay.clear();

    expect(overlayLayer(ornate)).toBeUndefined();
    expect(ornate.stage.getLayers()).toHaveLength(Object.keys(ornate.layers).length);
  });

  it("leaves nothing in the export, the history snapshot or the save guard's count", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    ornate.history.rebase();
    const exported = structuredClone(ornate.export());
    const byLayer = structuredClone(ornate.exportByLayer());
    const blueprint = makeBlueprintDefinition({ externalId: "bp", ornateShapes: exported });

    const overlay = createReviewOverlay(ornate, vi.fn());
    overlay.setBoxes([box("a"), box("b", { label: "x -> y" })]);
    overlay.setHighlight("a");

    expect(ornate.export()).toEqual(exported);
    expect(ornate.exportByLayer()).toEqual(byLayer);
    expect(ornate.history.getState().undoDepth).toBe(0);
    expect(
      checkExportComplete({
        externalId: "bp",
        exportedShapes: ornate.export(),
        exportFailedCount: 0,
        base: blueprint,
        lastSaved: blueprint,
        canvasLoadSettled: true,
        canUndo: false,
        ruleLoadComplete: true,
      })
    ).toEqual({ ok: true });
    // Nothing on the overlay can be serialized, even if it were reached some other way.
    for (const node of overlayLayer(ornate)?.getChildren() ?? []) {
      expect(node.getAttr("preventSerialize")).toBe(true);
    }
    expect(ornate.history.canUndo).toBe(false);

    overlay.clear();
    expect(ornate.export()).toEqual(exported);
  });

  it("emphasises the boxes of the highlighted change", () => {
    const overlay = createReviewOverlay(ornate, vi.fn());
    overlay.setBoxes([box("a"), box("b")]);
    const widths = () =>
      overlayLayer(ornate)
        ?.find<import("konva").default.Rect>(".updates-review-box")
        .map((node) => node.strokeWidth());
    const plain = widths();

    overlay.setHighlight("b");

    expect(widths()?.[0]).toBe(plain?.[0]);
    expect(widths()?.[1]).toBeGreaterThan(plain?.[1] ?? 0);
    overlay.setHighlight(undefined);
    expect(widths()).toEqual(plain);
  });

  it("redraws only the boxes of the rows that gain or lose the highlight", () => {
    const overlay = createReviewOverlay(ornate, vi.fn());
    overlay.setBoxes([box("a"), box("b"), box("c", { label: "x -> y", kind: "assetChanged" })]);
    const nodes = () => overlayLayer(ornate)?.find(".updates-review-box") ?? [];
    const before = nodes();

    overlay.setHighlight("b");
    overlay.setHighlight("c");

    // The same nodes stay on the layer: nothing was destroyed and rebuilt.
    expect(nodes()).toEqual(before);
    const [a, b, c] = before as import("konva").default.Rect[];
    expect(b.strokeWidth()).toBe(1.5);
    expect(c.strokeWidth()).toBe(3);
    expect(a.strokeWidth()).toBe(1.5);
  });

  describe("a press on a box", () => {
    const press = (x: number, y: number, target: import("konva").default.Node, button = 0) => {
      ornate.stage.setPointersPositions({ clientX: x, clientY: y });
      ornate.stage.fire("mousedown", { ...mouse(button, x, y), target });
      ornate.stage.fire("mouseup", { ...mouse(button, x, y), target });
    };

    it("is a click on the review only: nothing under it is selected", () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const onBoxClick = vi.fn();
      const overlay = createReviewOverlay(ornate, onBoxClick);
      overlay.setBoxes([box("a", { rect: { x: 100, y: 100, width: 50, height: 20 } })]);
      ornate.activeTool = ornate.tools.SELECT;
      const select = vi.spyOn(ornate.transformer, "setSelectedNodes");

      press(110, 110, sheet);

      expect(onBoxClick).toHaveBeenCalledWith(expect.objectContaining({ rowId: "a" }));
      expect(select).not.toHaveBeenCalled();

      // Anywhere else on the same sheet, the Select tool still selects it.
      press(600, 600, sheet);
      expect(select).toHaveBeenCalledWith([sheet], false);
      expect(onBoxClick).toHaveBeenCalledTimes(1);
    });

    it.each(["RECT", "CIRCLE", "LINE", "PATH", "TEXT", "HAND"] as const)(
      "does not claim the press for the %s tool: it works over a box",
      (name) => {
        const sheet = addTestSheet(ornate, { id: "sheet-a" });
        const onBoxClick = vi.fn();
        const overlay = createReviewOverlay(ornate, onBoxClick);
        overlay.setBoxes([box("a", { rect: { x: 100, y: 100, width: 50, height: 20 } })]);
        const onMouseDown = vi.fn();
        const onMouseUp = vi.fn();
        ornate.activeTool = { ...ornate.tools[name], onMouseDown, onMouseUp };

        press(110, 110, sheet);
        expect(onMouseDown).toHaveBeenCalledTimes(1);
        expect(onMouseUp).toHaveBeenCalledTimes(1);
        expect(onBoxClick).not.toHaveBeenCalled();

        press(600, 600, sheet);
        expect(onMouseDown).toHaveBeenCalledTimes(2);
        expect(onMouseUp).toHaveBeenCalledTimes(2);
      }
    );

    it("keeps the clicks of a drawing in progress", () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const overlay = createReviewOverlay(ornate, vi.fn());
      overlay.setBoxes([box("a", { rect: { x: 100, y: 100, width: 50, height: 20 } })]);
      const onMouseDown = vi.fn();
      ornate.activeTool = { ...ornate.tools.LINE, isDrawing: true, onMouseDown } as never;

      press(110, 110, sheet);

      expect(onMouseDown).toHaveBeenCalledTimes(1);
    });

    it("leaves a right press (pan, context menu) to the canvas", () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const overlay = createReviewOverlay(ornate, vi.fn());
      overlay.setBoxes([box("a", { rect: { x: 100, y: 100, width: 50, height: 20 } })]);
      const startDrag = vi.spyOn(ornate.stage, "startDrag");

      press(110, 110, sheet, 2);

      expect(startDrag).toHaveBeenCalled();
    });

    it("goes back to the tools once the overlay is cleared", () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const overlay = createReviewOverlay(ornate, vi.fn());
      overlay.setBoxes([box("a", { rect: { x: 100, y: 100, width: 50, height: 20 } })]);
      const onMouseDown = vi.fn();
      ornate.activeTool = { ...ornate.tools.RECT, onMouseDown };

      overlay.clear();
      press(110, 110, sheet);

      expect(onMouseDown).toHaveBeenCalledTimes(1);
    });
  });

  it("reports a click on the smallest box under the pointer, but not a drag or another button", () => {
    const onBoxClick = vi.fn();
    const overlay = createReviewOverlay(ornate, onBoxClick);
    ornate.activeTool = ornate.tools.SELECT;
    overlay.setBoxes([
      box("big", { rect: { x: 0, y: 0, width: 400, height: 400 } }),
      box("small", { rect: { x: 100, y: 100, width: 50, height: 20 } }),
    ]);

    click(110, 110);
    expect(onBoxClick).toHaveBeenLastCalledWith({ rowId: "small", clientX: 110, clientY: 110 });
    click(300, 300);
    expect(onBoxClick).toHaveBeenLastCalledWith({ rowId: "big", clientX: 300, clientY: 300 });
    onBoxClick.mockClear();

    click(600, 600);
    click(110, 110, 2);
    ornate.stage.setPointersPositions({ clientX: 140, clientY: 110 });
    ornate.stage.fire("mousedown", mouse(0, 110, 110));
    ornate.stage.fire("mouseup", mouse(0, 140, 110));
    expect(onBoxClick).not.toHaveBeenCalled();
  });

  it("finds boxes through the stage's zoom and position", () => {
    const onBoxClick = vi.fn();
    const overlay = createReviewOverlay(ornate, onBoxClick);
    ornate.activeTool = ornate.tools.SELECT;
    overlay.setBoxes([box("a", { rect: { x: 100, y: 100, width: 50, height: 20 } })]);
    ornate.stage.scale({ x: 2, y: 2 });
    ornate.stage.position({ x: 10, y: 20 });

    click(10 + 2 * 120, 20 + 2 * 110);

    expect(onBoxClick).toHaveBeenCalledWith(expect.objectContaining({ rowId: "a" }));
  });

  it("stops listening once cleared", () => {
    const onBoxClick = vi.fn();
    const overlay = createReviewOverlay(ornate, onBoxClick);
    overlay.setBoxes([box("a")]);
    overlay.clear();

    click(110, 110);

    expect(onBoxClick).not.toHaveBeenCalled();
  });

  it("keeps labels the same size on screen however far the stage is zoomed", () => {
    const overlay = createReviewOverlay(ornate, vi.fn());
    overlay.setBoxes([box("a", { kind: "assetChanged", label: "a -> b" })]);
    ornate.stage.scale({ x: 0.5, y: 0.5 });
    ornate.stage.fire("scaleXChange");

    const label = overlayLayer(ornate)?.findOne(".updates-review-label");
    expect(label?.scaleX()).toBe(2);
  });

  describe("after pages", () => {
    const afterPage = {
      sheetId: "sheet-a",
      config: {
        fileReference: { space: "sp", externalId: "new.pdf" } as InstanceReference,
        x: 100,
        y: 50,
        width: 1000,
        height: 800,
      },
    };

    it("shows the new page in place of a sheet, under the boxes, and removes it again", () => {
      ornate.registerFileUrlExplodeMerge({
        getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      });
      const overlay = createReviewOverlay(ornate, vi.fn());
      overlay.setBoxes([box("a")]);

      overlay.setAfterPages([afterPage]);

      const layer = overlayLayer(ornate);
      const page = layer?.findOne("#updates-review-after-sheet-a");
      expect(page?.getAttr("fileReference")).toEqual({ space: "sp", externalId: "new.pdf" });
      expect(page?.x()).toBe(100);
      expect(page?.getAttr("preventSerialize")).toBe(true);
      expect(page?.zIndex()).toBe(0);

      overlay.setAfterPages([]);
      expect(layer?.findOne("#updates-review-after-sheet-a")).toBeUndefined();
      expect(layer?.find(".updates-review-box")).toHaveLength(1);
    });

    it("follows its sheet when the sheet moves", () => {
      ornate.registerFileUrlExplodeMerge({
        getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      });
      const overlay = createReviewOverlay(ornate, vi.fn());
      overlay.setAfterPages([afterPage]);
      const page = () => overlayLayer(ornate)?.findOne("#updates-review-after-sheet-a");

      overlay.setAfterPages([
        { ...afterPage, config: { ...afterPage.config, x: 400, y: 300, scaleX: 2, scaleY: 2 } },
      ]);

      expect(overlayLayer(ornate)?.find("#updates-review-after-sheet-a")).toHaveLength(1);
      expect(page()?.x()).toBe(400);
      expect(page()?.y()).toBe(300);
      expect(page()?.scaleX()).toBe(2);
    });

    it("never exports the page, and removes it with the layer", () => {
      ornate.registerFileUrlExplodeMerge({
        getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      });
      const exported = structuredClone(ornate.export());
      const overlay = createReviewOverlay(ornate, vi.fn());

      overlay.setAfterPages([afterPage]);

      expect(ornate.export()).toEqual(exported);
      expect(ornate.history.getState().undoDepth).toBe(0);
      overlay.clear();
      expect(ornate.stage.find("#updates-review-after-sheet-a")).toHaveLength(0);
    });

    it("shows no page when the blueprint's file hooks aren't registered", () => {
      const overlay = createReviewOverlay(ornate, vi.fn());

      overlay.setAfterPages([afterPage]);

      expect(ornate.stage.find("#updates-review-after-sheet-a")).toHaveLength(0);
    });
  });
});
