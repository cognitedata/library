/**
 * REGRESSION: deleting several sheets and undoing must bring every sheet back immediately.
 *
 * Undo builds a sheet before attaching it to the canvas. A parked (cached) raster used to be
 * mounted while the sheet was still detached, so it was dropped and the sheet stayed an empty
 * shell until the page rebuilt it with a full download (slow sheets + the loading overlay).
 * Only the PDF rasterizer and the URL/annotation fetchers are mocked; Konva and history are real.
 */
import { deleteSelectedShapes } from "@/ornate/react/components/context-menu/controls/delete-selected-shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { type Mock, afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// The PDF rasterizer needs canvas and a worker; stubbed so the call count proves no re-render happens.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { fileUrlNodeHasPdfContent } from "@/ornate/file-url-hydration";
import { CogniteOrnate, type OrnateExport } from "@/ornate/ornate";
import { FileURL } from "@/ornate/shapes";
import { type OrnateFileURLConfig, isFileUrlLoadInFlight } from "@/ornate/shapes/file-url/file-url";
import {
  clearParkedRasters,
  getParkedRasterCountForTesting,
} from "@/ornate/shapes/file-url/parked-raster-cache";
import { pdfToImage } from "@/ornate/shapes/file-url/pdf-to-image";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";

const SHEET_COUNT = 6;
const sheetIds = Array.from({ length: SHEET_COUNT }, (_, i) => `sheet-${i + 1}`);

function mockImage(width = 100, height = 100): HTMLImageElement {
  const image = new Image();
  Object.defineProperty(image, "naturalWidth", { value: width, configurable: true });
  Object.defineProperty(image, "naturalHeight", { value: height, configurable: true });
  Object.defineProperty(image, "width", { value: width, configurable: true });
  Object.defineProperty(image, "height", { value: height, configurable: true });
  return image;
}

/** Resolves pending promise chains without letting timers or animation frames run. */
const flushMicrotasks = async () => {
  for (let i = 0; i < 20; i++) await Promise.resolve();
};

describe("undo restores deleted sheets immediately", () => {
  let ornate: CogniteOrnate;
  let getURLFunc: Mock<(config: OrnateFileURLConfig) => Promise<ArrayBuffer>>;
  let getAnnotationsFunc: Mock<(config: OrnateFileURLConfig) => Promise<OrnateFileAnnotation[]>>;

  const sheetNode = (id: string) => ornate.layers.main.findOne(`#${id}`) as Konva.Group | undefined;
  const mounted = (id: string) => {
    const node = sheetNode(id);
    return Boolean(node && fileUrlNodeHasPdfContent(node));
  };
  const fileUrlExport = (): OrnateExport =>
    ornate.export().filter((s) => s.attrs?.type === "FILE_URL");

  const addSheet = (id: string, index: number) => {
    ornate.addShape([
      new FileURL({
        id,
        type: "FILE_URL",
        name: "FILE_URL",
        x: index * 250,
        y: 0,
        width: 200,
        height: 150,
        mimeType: "pdf",
        fileReference: {
          space: "test-space",
          externalId: `file-${id}`,
          view: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
        },
        getURLFunc,
        getAnnotationsFunc,
      }),
    ]);
  };

  const deleteSheet = (id: string) => {
    const node = sheetNode(id);
    if (!node) throw new Error(`missing ${id}`);
    deleteSelectedShapes([node], ornate, vi.fn());
  };

  beforeEach(async () => {
    clearParkedRasters();
    vi.mocked(pdfToImage).mockResolvedValue({
      image: mockImage(),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    getURLFunc = vi.fn().mockResolvedValue(new ArrayBuffer(8));
    getAnnotationsFunc = vi
      .fn()
      .mockResolvedValue([
        { id: "ann-1", x: 0.1, y: 0.1, width: 0.1, height: 0.1, metadata: { page: 1 } },
      ]);
    mountOrnateContainer("undo-sheets-host");
    ornate = new CogniteOrnate({ container: "#undo-sheets-host" });
    ornate.registerFileUrlExplodeMerge({ getURLFunc, getAnnotationsFunc });

    sheetIds.forEach(addSheet);
    await vi.waitFor(() => expect(sheetIds.every(mounted)).toBe(true));
    await vi.waitFor(() => expect(getAnnotationsFunc).toHaveBeenCalledTimes(SHEET_COUNT));
    await flushMicrotasks();
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    clearParkedRasters();
    vi.clearAllMocks();
  });

  it("delete 6 sheets one by one, undo 6: every sheet mounts without download, render or fetch", async () => {
    for (const id of sheetIds) deleteSheet(id);
    expect(sheetIds.some((id) => sheetNode(id))).toBe(false);
    expect(getParkedRasterCountForTesting()).toBe(SHEET_COUNT);

    const urlCalls = getURLFunc.mock.calls.length;
    vi.mocked(pdfToImage).mockClear();
    getAnnotationsFunc.mockClear();

    for (let i = 0; i < SHEET_COUNT; i++) {
      ornate.history.undo();
      // Same task as the undo: no timers and no animation frames have run yet.
      await flushMicrotasks();
    }
    expect(sheetIds.filter(mounted)).toEqual(sheetIds);
    // The download only runs afterwards, in the background, for sharper zoom.
    expect(getURLFunc.mock.calls.length).toBeLessThanOrEqual(urlCalls + SHEET_COUNT);
    expect(pdfToImage).not.toHaveBeenCalled();
    expect(getAnnotationsFunc).not.toHaveBeenCalled();
    expect(sheetIds.some((id) => isFileUrlLoadInFlight(sheetNode(id) as Konva.Node))).toBe(false);
  });

  it("rebuilding sheets while undo restores are still loading destroys none of them", async () => {
    deleteSheet("sheet-1");
    // No parked raster: the restore takes the slow path and its download is still pending.
    clearParkedRasters();
    let resolveUrl!: (data: ArrayBuffer) => void;
    getURLFunc.mockImplementationOnce(
      () =>
        new Promise<ArrayBuffer>((resolve) => {
          resolveUrl = resolve;
        })
    );

    ornate.history.undo();
    const restoring = sheetNode("sheet-1");
    expect(restoring && isFileUrlLoadInFlight(restoring)).toBe(true);

    expect(ornate.importFileUrlShapesNeedingHydration(fileUrlExport())).toBe(0);
    expect(sheetNode("sheet-1")).toBe(restoring);

    resolveUrl(new ArrayBuffer(8));
    await vi.waitFor(() => expect(mounted("sheet-1")).toBe(true));
    expect(sheetNode("sheet-1")).toBe(restoring);
  });

  it("rebuilding other sheets does not push deleted sheets out of the cache", async () => {
    deleteSheet("sheet-1");
    deleteSheet("sheet-2");
    expect(getParkedRasterCountForTesting()).toBe(2);

    // A page reload/rebuild destroys sheets without a user delete: they are not parked.
    for (const id of sheetIds.slice(2)) sheetNode(id)?.destroy();
    expect(getParkedRasterCountForTesting()).toBe(2);

    vi.mocked(pdfToImage).mockClear();
    ornate.history.undo();
    ornate.history.undo();
    await flushMicrotasks();
    expect(mounted("sheet-1")).toBe(true);
    expect(mounted("sheet-2")).toBe(true);
    expect(pdfToImage).not.toHaveBeenCalled();
  });
});
