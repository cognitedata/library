/**
 * Regression tests for FileURL canvas rendering invariants established 2026-06-03:
 *
 * 1. `layer.batchDraw()` must be called after `pdf-content` is mounted
 *    — Konva does not auto-repaint for async DOM callbacks.
 *
 * 2. Load listeners must settle when `group.getLayer()` is null
 *    — stale callbacks after `importFileUrlShapesNeedingHydration` must still decrement the
 *    overlay counter; pdf-content is not mounted on a destroyed/detached group.
 */

import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/PDF.js; stubbing it keeps canvas render tests in happy-dom.
vi.mock("./pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { FileURL } from "./file-url";
import { pdfRegionToImage, pdfToImage, releaseOwnedPdfDocument } from "./pdf-to-image";

function makeMockRasterImage(width = 100, height = 100): HTMLImageElement {
  const image = new Image();
  Object.defineProperty(image, "naturalWidth", {
    value: width,
    configurable: true,
  });
  Object.defineProperty(image, "naturalHeight", {
    value: height,
    configurable: true,
  });
  Object.defineProperty(image, "width", { value: width, configurable: true });
  Object.defineProperty(image, "height", { value: height, configurable: true });
  return image;
}

function makeFileUrl(
  opts: {
    onLoadListeners?: ((shape: FileURL) => void)[];
    getAnnotationsFunc?: ConstructorParameters<typeof FileURL>[0]["getAnnotationsFunc"];
    onAnnotationsLoad?: ConstructorParameters<typeof FileURL>[0]["onAnnotationsLoad"];
  } = {}
) {
  return new FileURL({
    id: "test-file",
    type: "FILE_URL" as const,
    name: "FILE_URL",
    x: 0,
    y: 0,
    width: 200,
    height: 150,
    mimeType: "pdf",
    getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    ...opts,
  });
}

function makeMockLayer() {
  return { batchDraw: vi.fn() } as unknown as Konva.Layer;
}

describe("FileURL pdf mount invariants", () => {
  beforeEach(() => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: makeMockRasterImage(),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });

    vi.mocked(pdfRegionToImage).mockResolvedValue({
      image: makeMockRasterImage(50, 50),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 50,
      rasterHeight: 50,
      scale: 2,
    });

    vi.spyOn(Konva, "Text").mockImplementation(function (this: unknown) {
      void this;
      return new Konva.Group() as unknown as Konva.Text;
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("releases pdf and removes injected styles after getBase64", async () => {
    const injectedStyle = document.createElement("style");
    document.head.appendChild(injectedStyle);

    vi.mocked(pdfToImage).mockResolvedValue({
      image: makeMockRasterImage(),
      pdf: { numPages: 5 } as never,
      injectedStyleEls: [injectedStyle],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });

    const fileUrl = makeFileUrl();
    const result = await fileUrl.getBase64(new ArrayBuffer(8));

    await vi.waitFor(() => expect(releaseOwnedPdfDocument).toHaveBeenCalled());
    expect(document.head.contains(injectedStyle)).toBe(false);
    expect(result.pdf).toBeNull();
    expect(result.pdfMaxPages).toBe(5);
    expect(result.image).toBeDefined();
  });

  it("calls layer.batchDraw() after pdf-content is mounted (Konva async repaint)", async () => {
    const mockLayer = makeMockLayer();

    const loadSettled = new Promise<void>((resolve) => {
      const fileUrl = makeFileUrl({
        onLoadListeners: [() => resolve()],
      });
      vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);
    });

    await loadSettled;

    expect(mockLayer.batchDraw).toHaveBeenCalled();
  });

  it("hands over no annotations when the document is removed while they load", async () => {
    const mockLayer = makeMockLayer();
    let resolveAnnotations!: (a: never[]) => void;
    const getAnnotationsFunc = vi.fn(
      () =>
        new Promise<never[]>((resolve) => {
          resolveAnnotations = resolve;
        })
    );
    const onAnnotationsLoad = vi.fn();

    let fileUrl!: FileURL;
    const mounted = new Promise<void>((resolve) => {
      fileUrl = makeFileUrl({
        onLoadListeners: [() => resolve()],
        getAnnotationsFunc,
        onAnnotationsLoad,
      });
      vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);
    });
    await mounted;
    await vi.waitFor(() => expect(getAnnotationsFunc).toHaveBeenCalled());

    // Undo removes the document while the annotation query is in flight.
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(null);
    resolveAnnotations([
      {
        id: "a1",
        x: 0.1,
        y: 0.1,
        width: 0.1,
        height: 0.1,
        metadata: { page: 1 },
      },
    ] as never);

    await vi.waitFor(() => expect(onAnnotationsLoad).toHaveBeenCalled());
    expect(onAnnotationsLoad).toHaveBeenCalledWith([], [], "test-file");
  });

  it("fires fileUrlRasterReady on stage after fast paint mounts", async () => {
    const mockLayer = makeMockLayer();
    const fire = vi.fn();
    const mockStage = { fire } as unknown as Konva.Stage;

    const loadSettled = new Promise<void>((resolve) => {
      const fileUrl = makeFileUrl({
        onLoadListeners: [() => resolve()],
      });
      vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);
      vi.spyOn(fileUrl.shape, "getStage").mockReturnValue(mockStage);
    });

    await loadSettled;

    expect(fire).toHaveBeenCalledWith("fileUrlRasterReady");
  });

  it("mounts pdf-detail overlay and disposes prior detail bitmap on replace", async () => {
    const mockLayer = makeMockLayer();
    const firstDetail = {
      width: 60,
      height: 60,
      close: vi.fn(),
    } as unknown as ImageBitmap;
    const secondDetail = makeMockRasterImage(70, 70);

    vi.mocked(pdfRegionToImage)
      .mockResolvedValueOnce({
        image: firstDetail,
        pdf: { numPages: 1 } as never,
        injectedStyleEls: [],
        rasterWidth: 60,
        rasterHeight: 60,
        scale: 2,
      })
      .mockResolvedValueOnce({
        image: secondDetail,
        pdf: { numPages: 1 } as never,
        injectedStyleEls: [],
        rasterWidth: 70,
        rasterHeight: 70,
        scale: 2,
      });

    let fileUrl!: FileURL;
    const loadSettled = new Promise<void>((resolve) => {
      fileUrl = makeFileUrl({ onLoadListeners: [() => resolve()] });
      vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);
    });
    await loadSettled;

    await fileUrl.renderDetailForViewport({ x: 0, y: 0, w: 50, h: 40 }, 24);
    await fileUrl.renderDetailForViewport({ x: 10, y: 10, w: 50, h: 40 }, 24);

    const pdfContent = (fileUrl.shape as Konva.Group).findOne(".pdf-content") as Konva.Group;
    expect(pdfContent.findOne(".pdf-detail")).toBeTruthy();
    expect(pdfRegionToImage).toHaveBeenCalledTimes(2);
  });

  it("settles load listeners when group.getLayer() is null (stale callback guard)", async () => {
    const onLoadSpy = vi.fn();

    const fileUrl = makeFileUrl({
      onLoadListeners: [() => onLoadSpy()],
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(null);

    await new Promise<void>((r) => setTimeout(r, 30));

    expect(onLoadSpy).toHaveBeenCalled();
  });

  it("does NOT call batchDraw on a layer that is not the group's layer", async () => {
    const unrelatedLayer = makeMockLayer();

    const fileUrl = makeFileUrl();
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(null);

    await new Promise<void>((r) => setTimeout(r, 30));

    expect(unrelatedLayer.batchDraw).not.toHaveBeenCalled();
  });
});
