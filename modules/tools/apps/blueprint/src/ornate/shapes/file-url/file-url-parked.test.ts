import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Mock pdf-to-image so tests run in jsdom without real PDF.js worker
vi.mock("./pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import {
  FileURL,
  type OrnateFileURLConfig,
  isFileUrlLoadInFlight,
  markFileUrlForUndo,
  pinDisplayedVersion,
} from "./file-url";
import {
  buildParkedRasterKey,
  clearParkedRasters,
  getParkedRasterCountForTesting,
  parkRaster,
  takeParkedRaster,
} from "./parked-raster-cache";
import { pdfRegionToImage, pdfToImage } from "./pdf-to-image";

const TEST_FILE_VIEW = {
  space: "cdf_cdm",
  externalId: "CogniteFile",
  version: "v1",
};

class MockImageBitmap {
  width: number;
  height: number;
  close = vi.fn();

  constructor(width = 200, height = 200) {
    this.width = width;
    this.height = height;
  }
}

function makeMockBitmap(
  width = 200,
  height = 200
): CanvasImageSource & { close: ReturnType<typeof vi.fn> } {
  return new MockImageBitmap(width, height) as never;
}

const dummyPdf = {
  numPages: 1,
  cleanup: vi.fn().mockResolvedValue(undefined),
} as never;

describe("FileURL parked raster & destroy invariants", () => {
  let stage: Konva.Stage;
  let layer: Konva.Layer;
  let container: HTMLDivElement;

  beforeEach(() => {
    clearParkedRasters();
    vi.mocked(pdfToImage).mockReset();
    vi.mocked(pdfRegionToImage).mockReset();
    vi.stubGlobal("ImageBitmap", MockImageBitmap);

    container = document.createElement("div");
    document.body.appendChild(container);

    stage = new Konva.Stage({
      container,
      width: 1000,
      height: 1000,
    });
    layer = new Konva.Layer();
    stage.add(layer);

    vi.spyOn(Konva, "Text").mockImplementation(function (this: unknown) {
      void this;
      return new Konva.Group() as never as Konva.Text;
    });
  });

  afterEach(() => {
    clearParkedRasters();
    stage.destroy();
    container.remove();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("parked hit skips getURLFunc and pdfToImage for the mount and fires listeners/attrs like a normal load", async () => {
    const mockImage = makeMockBitmap(800, 600);
    const parkKey = buildParkedRasterKey("test-space", "doc-123", 1);

    // Park an entry
    parkRaster(parkKey, {
      image: mockImage,
      rasterWidth: 800,
      rasterHeight: 600,
      pageUnscaledW: 400,
      pageUnscaledH: 300,
      pdfMaxPages: 5,
    });

    expect(getParkedRasterCountForTesting()).toBe(1);

    let getURLFuncCalled = false;
    let getURLFuncResolved = false;
    const getURLFunc = vi.fn().mockImplementation(async () => {
      getURLFuncCalled = true;
      await new Promise((r) => setTimeout(r, 25));
      getURLFuncResolved = true;
      return "https://cdf/doc-123.pdf";
    });

    const onLoad = vi.fn();
    const rasterReadyListener = vi.fn();
    stage.on("fileUrlRasterReady", rasterReadyListener);

    const fileUrl = new FileURL({
      id: "file-url-1",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 10,
      y: 20,
      width: 400,
      height: 300,
      mimeType: "pdf",
      fileReference: {
        space: "test-space",
        externalId: "doc-123",
        view: TEST_FILE_VIEW,
      },
      pageNumber: 1,
      getURLFunc,
      onLoadListeners: [onLoad],
    });

    const group = fileUrl.shape as Konva.Group;
    layer.add(group);

    // Mount happens synchronously or on microtask using parked raster:
    await vi.waitFor(() => expect(onLoad).toHaveBeenCalledWith(fileUrl));

    // pdfToImage must NOT have been called for mounting!
    expect(pdfToImage).not.toHaveBeenCalled();

    // At this moment, the mount already completed!
    expect(group.getAttr("PDFCurrentPage")).toBe(1);
    expect(group.getAttr("PDFMaxPages")).toBe(5);

    // Parked raster was taken from cache
    expect(getParkedRasterCountForTesting()).toBe(0);

    // Background fetch for pdfSource resolves and fires fileUrlRasterReady
    await vi.waitFor(() => expect(getURLFuncResolved).toBe(true));
    expect(getURLFuncCalled).toBe(true);
    expect(rasterReadyListener).toHaveBeenCalled();
  });

  it("late render after destroy closes its own image", async () => {
    const lateBitmap = makeMockBitmap(1200, 900);
    let resolvePdfRender!: (val: unknown) => void;

    vi.mocked(pdfToImage).mockImplementation(
      () =>
        new Promise((resolve) => {
          resolvePdfRender = () =>
            resolve({
              image: lateBitmap,
              rasterWidth: 1200,
              rasterHeight: 900,
              injectedStyleEls: [],
              pdf: dummyPdf,
              unscaledPageWidth: 400,
              unscaledPageHeight: 300,
            });
        })
    );

    const fileUrl = new FileURL({
      id: "late-render-file",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 400,
      height: 300,
      mimeType: "pdf",
      fileReference: {
        space: "test-space",
        externalId: "doc-late",
        view: TEST_FILE_VIEW,
      },
      pageNumber: 1,
      getURLFunc: vi.fn().mockResolvedValue("https://cdf/doc-late.pdf"),
    });

    const group = fileUrl.shape as Konva.Group;
    layer.add(group);

    // Trigger an upgrade render while pdfSource is set
    (fileUrl as never as { pdfSource: string }).pdfSource = "https://cdf/doc-late.pdf";
    (fileUrl as never as { kBaseImage: Konva.Image }).kBaseImage = new Konva.Image({
      image: makeMockBitmap(400, 300),
    });

    const renderPromise = fileUrl.renderAtScale(1200);

    // Destroy the group while render is in flight
    group.destroy();
    expect(fileUrl.isDestroyed()).toBe(true);

    // Now let the PDF render complete
    resolvePdfRender(null);
    await renderPromise;

    // The late rendered bitmap must be closed to avoid memory leak
    expect(lateBitmap.close).toHaveBeenCalledTimes(1);
  });

  it("repaints the mounted image on a copy switch and when undo restores the old copy", async () => {
    const ref = { space: "saved", externalId: "first", view: TEST_FILE_VIEW };
    const getURLFunc = vi.fn(
      async (config: OrnateFileURLConfig) => config.sheetCopyReference?.externalId ?? "source"
    );
    const first = makeMockBitmap();
    const second = makeMockBitmap();
    vi.mocked(pdfToImage).mockImplementation(async (payload) => ({
      image: payload === "second" ? second : first,
      pdf: dummyPdf,
      injectedStyleEls: [],
      rasterWidth: 200,
      rasterHeight: 200,
      unscaledPageWidth: 200,
      unscaledPageHeight: 200,
    }));
    const file = new FileURL({
      id: "file",
      type: "FILE_URL",
      width: 100,
      height: 100,
      mimeType: "application/pdf",
      getURLFunc,
    });
    const group = file.shape as Konva.Group;
    layer.add(group);
    const pixels = () => group.findOne<Konva.Image>("Image")?.image();
    await vi.waitFor(() => expect(pixels()).toBe(first));
    pinDisplayedVersion(group, "same", ref);
    await Promise.resolve();
    expect(getURLFunc).toHaveBeenCalledTimes(1);
    group.setAttr("sheetCopyReference", { ...ref, externalId: "second" });
    await vi.waitFor(() => expect(pixels()).toBe(second));
    group.setAttr("sheetCopyReference", ref);
    await vi.waitFor(() => expect(pixels()).toBe(first));
    expect(group.width()).toBe(100);
  });

  it("late detail render after destroy closes its own image", async () => {
    const lateDetailBitmap = makeMockBitmap(600, 600);
    let resolveDetailRender!: (val: unknown) => void;

    vi.mocked(pdfRegionToImage).mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveDetailRender = () =>
            resolve({
              image: lateDetailBitmap,
              rasterWidth: 600,
              rasterHeight: 600,
              scale: 2,
              injectedStyleEls: [],
              pdf: dummyPdf,
            });
        })
    );

    const fileUrl = new FileURL({
      id: "late-detail-file",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 400,
      height: 300,
      mimeType: "pdf",
      fileReference: {
        space: "test-space",
        externalId: "doc-detail",
        view: TEST_FILE_VIEW,
      },
      pageNumber: 1,
      getURLFunc: vi.fn().mockResolvedValue("https://cdf/doc-detail.pdf"),
    });

    const group = fileUrl.shape as Konva.Group;
    layer.add(group);

    // Setup fields for renderDetailForViewport
    (fileUrl as never as { pdfSource: string }).pdfSource = "https://cdf/doc-detail.pdf";
    const baseImg = new Konva.Image({ image: makeMockBitmap(400, 300) });
    (fileUrl as never as { kBaseImage: Konva.Image }).kBaseImage = baseImg;
    const contentGroup = new Konva.Group();
    group.add(contentGroup);
    (fileUrl as never as { pdfContentGroup: Konva.Group }).pdfContentGroup = contentGroup;
    (fileUrl as never as { pageUnscaledW: number }).pageUnscaledW = 400;
    (fileUrl as never as { pageUnscaledH: number }).pageUnscaledH = 300;
    (fileUrl as never as { displayLayoutW: number }).displayLayoutW = 400;
    (fileUrl as never as { displayLayoutH: number }).displayLayoutH = 300;

    const detailPromise = fileUrl.renderDetailForViewport({ x: 0, y: 0, w: 200, h: 200 }, 15);

    // Destroy group while detail render is in flight
    group.destroy();
    expect(fileUrl.isDestroyed()).toBe(true);

    // Resolve the late detail render
    resolveDetailRender(null);
    await detailPromise;

    // The detail image must be closed
    expect(lateDetailBitmap.close).toHaveBeenCalledTimes(1);
  });

  it("destroy during the URL fetch still settles load listeners once", async () => {
    let resolveUrl!: (url: string) => void;
    const getURLFunc = vi.fn(
      () =>
        new Promise<string>((resolve) => {
          resolveUrl = resolve;
        })
    );
    const onLoad = vi.fn();
    const onAnnotationsLoad = vi.fn();

    const fileUrl = new FileURL({
      id: "destroy-during-url",
      type: "FILE_URL",
      name: "FILE_URL",
      mimeType: "pdf",
      fileReference: { space: "test-space", externalId: "doc-url", view: TEST_FILE_VIEW },
      getURLFunc,
      onLoadListeners: [onLoad],
      onAnnotationsLoad,
    });
    layer.add(fileUrl.shape as Konva.Group);

    await vi.waitFor(() => expect(getURLFunc).toHaveBeenCalled());
    (fileUrl.shape as Konva.Group).destroy();
    resolveUrl("https://cdf/doc-url.pdf");

    await vi.waitFor(() => expect(onLoad).toHaveBeenCalledTimes(1));
    expect(onAnnotationsLoad).toHaveBeenCalledWith([], [], "destroy-during-url");
    expect(pdfToImage).not.toHaveBeenCalled();
  });

  it("destroy during the mount render closes the image and settles load listeners once", async () => {
    const lateBitmap = makeMockBitmap(800, 600);
    let resolveRender!: () => void;
    vi.mocked(pdfToImage).mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveRender = () =>
            resolve({
              image: lateBitmap,
              rasterWidth: 800,
              rasterHeight: 600,
              injectedStyleEls: [],
              pdf: dummyPdf,
              unscaledPageWidth: 400,
              unscaledPageHeight: 300,
            });
        })
    );
    const onLoad = vi.fn();

    const fileUrl = new FileURL({
      id: "destroy-during-render",
      type: "FILE_URL",
      name: "FILE_URL",
      mimeType: "pdf",
      fileReference: { space: "test-space", externalId: "doc-render", view: TEST_FILE_VIEW },
      getURLFunc: vi.fn().mockResolvedValue("https://cdf/doc-render.pdf"),
      onLoadListeners: [onLoad],
    });
    layer.add(fileUrl.shape as Konva.Group);

    await vi.waitFor(() => expect(pdfToImage).toHaveBeenCalled());
    (fileUrl.shape as Konva.Group).destroy();
    resolveRender();

    await vi.waitFor(() => expect(onLoad).toHaveBeenCalledTimes(1));
    expect(lateBitmap.close).toHaveBeenCalledTimes(1);
    expect(getParkedRasterCountForTesting()).toBe(0);
  });

  it("destroy during the annotation fetch reports no annotations", async () => {
    const parkKey = buildParkedRasterKey("test-space", "doc-ann", 1);
    parkRaster(parkKey, {
      image: makeMockBitmap(400, 300),
      rasterWidth: 400,
      rasterHeight: 300,
      pageUnscaledW: 400,
      pageUnscaledH: 300,
      pdfMaxPages: 1,
    });
    let resolveAnnotations!: () => void;
    const getAnnotationsFunc = vi.fn(
      () =>
        new Promise<never[]>((resolve) => {
          resolveAnnotations = () => resolve([]);
        })
    );
    const onLoad = vi.fn();
    const onAnnotationsLoad = vi.fn();

    const fileUrl = new FileURL({
      id: "destroy-during-annotations",
      type: "FILE_URL",
      name: "FILE_URL",
      mimeType: "pdf",
      fileReference: { space: "test-space", externalId: "doc-ann", view: TEST_FILE_VIEW },
      getURLFunc: vi.fn().mockResolvedValue("https://cdf/doc-ann.pdf"),
      getAnnotationsFunc,
      onLoadListeners: [onLoad],
      onAnnotationsLoad,
    });
    layer.add(fileUrl.shape as Konva.Group);

    await vi.waitFor(() => expect(getAnnotationsFunc).toHaveBeenCalled());
    expect(getAnnotationsFunc).toHaveBeenCalledWith(
      expect.objectContaining({ acceptStaleAnnotations: true })
    );
    (fileUrl.shape as Konva.Group).destroy();
    resolveAnnotations();

    await vi.waitFor(() => expect(onAnnotationsLoad).toHaveBeenCalledTimes(1));
    expect(onAnnotationsLoad).toHaveBeenCalledWith([], [], "destroy-during-annotations");
    expect(onLoad).toHaveBeenCalledTimes(1);
  });

  it("parks base image upon destroy and does not close parked bitmap", async () => {
    const baseBitmap = makeMockBitmap(400, 300);

    const fileUrl = new FileURL({
      id: "file-park-on-destroy",
      type: "FILE_URL",
      name: "FILE_URL",
      x: 0,
      y: 0,
      width: 400,
      height: 300,
      mimeType: "pdf",
      fileReference: {
        space: "park-space",
        externalId: "doc-park",
        view: TEST_FILE_VIEW,
      },
      pageNumber: 1,
      getURLFunc: vi.fn().mockResolvedValue("https://cdf/doc-park.pdf"),
    });

    const group = fileUrl.shape as Konva.Group;
    layer.add(group);

    // Simulate mounted base image
    (fileUrl as never as { currentImageSource: CanvasImageSource }).currentImageSource = baseBitmap;
    (fileUrl as never as { kBaseImage: Konva.Image }).kBaseImage = new Konva.Image({
      image: baseBitmap,
    });
    group.setAttr("PDFMaxPages", 7);

    markFileUrlForUndo(group);
    group.destroy();

    expect(fileUrl.isDestroyed()).toBe(true);
    // Base bitmap was parked, NOT closed!
    expect(baseBitmap.close).not.toHaveBeenCalled();

    const parkKey = buildParkedRasterKey("park-space", "doc-park", 1);
    const parked = takeParkedRaster(parkKey);
    expect(parked).not.toBeNull();
    expect(parked?.image).toBe(baseBitmap);
    expect(parked?.pdfMaxPages).toBe(7);
  });

  const parkSheet = (externalId: string, image = makeMockBitmap(400, 300), annotations?: never[]) =>
    parkRaster(buildParkedRasterKey("test-space", externalId, 1), {
      image,
      rasterWidth: 400,
      rasterHeight: 300,
      pageUnscaledW: 400,
      pageUnscaledH: 300,
      pdfMaxPages: 1,
      annotations,
    });

  const sheetConfig = (
    externalId: string,
    extra: Partial<OrnateFileURLConfig> = {}
  ): OrnateFileURLConfig => ({
    id: `sheet-${externalId}`,
    type: "FILE_URL",
    name: "FILE_URL",
    width: 400,
    height: 300,
    mimeType: "pdf",
    fileReference: { space: "test-space", externalId, view: TEST_FILE_VIEW },
    pageNumber: 1,
    getURLFunc: vi.fn().mockResolvedValue(`https://cdf/${externalId}.pdf`),
    ...extra,
  });

  it("a parked restore attached right after construction mounts its content (undo order)", async () => {
    parkSheet("doc-undo");
    const onLoad = vi.fn();
    const fileUrl = new FileURL(sheetConfig("doc-undo", { onLoadListeners: [onLoad] }));
    const group = fileUrl.shape as Konva.Group;
    expect(isFileUrlLoadInFlight(group)).toBe(true);
    layer.add(group);

    await vi.waitFor(() => expect(onLoad).toHaveBeenCalledTimes(1));
    expect(group.findOne(".pdf-content")).toBeDefined();
    expect(isFileUrlLoadInFlight(group)).toBe(false);
    expect(pdfToImage).not.toHaveBeenCalled();
  });

  it("a parked restore reuses the parked annotations instead of fetching", async () => {
    const annotation = {
      id: "ann-1",
      x: 0.1,
      y: 0.1,
      width: 0.1,
      height: 0.1,
      metadata: { page: 1 },
    };
    parkSheet("doc-anns", makeMockBitmap(400, 300), [annotation] as never[]);
    const getAnnotationsFunc = vi.fn().mockResolvedValue([]);
    const onAnnotationsLoad = vi.fn();
    const fileUrl = new FileURL(sheetConfig("doc-anns", { getAnnotationsFunc, onAnnotationsLoad }));
    layer.add(fileUrl.shape as Konva.Group);

    await vi.waitFor(() => expect(onAnnotationsLoad).toHaveBeenCalledTimes(1));
    expect(getAnnotationsFunc).not.toHaveBeenCalled();
  });

  it("a sheet destroyed before it attaches puts its raster back in the cache", async () => {
    const image = makeMockBitmap(400, 300);
    parkSheet("doc-gone", image);
    const onLoad = vi.fn();
    const fileUrl = new FileURL(sheetConfig("doc-gone", { onLoadListeners: [onLoad] }));
    (fileUrl.shape as Konva.Group).destroy();

    await vi.waitFor(() => expect(onLoad).toHaveBeenCalledTimes(1));
    expect(image.close).not.toHaveBeenCalled();
    expect(takeParkedRaster(buildParkedRasterKey("test-space", "doc-gone", 1))?.image).toBe(image);
  });

  it("a sheet that never attaches re-parks its raster and loads normally", async () => {
    const image = makeMockBitmap(400, 300);
    parkSheet("doc-detached", image);
    const fileUrl = new FileURL(sheetConfig("doc-detached"));

    await vi.waitFor(() => expect(fileUrl.config.getURLFunc).toHaveBeenCalled(), {
      timeout: 2000,
    });
    expect(image.close).not.toHaveBeenCalled();
    expect(getParkedRasterCountForTesting()).toBe(1);
  });

  it("only sheets marked for undo are parked on destroy", () => {
    const markedImage = makeMockBitmap(400, 300);
    const plainImage = makeMockBitmap(400, 300);
    const mount = (externalId: string, image: CanvasImageSource) => {
      const fileUrl = new FileURL(sheetConfig(externalId));
      const group = fileUrl.shape as Konva.Group;
      layer.add(group);
      (fileUrl as never as { currentImageSource: CanvasImageSource }).currentImageSource = image;
      (fileUrl as never as { kBaseImage: Konva.Image }).kBaseImage = new Konva.Image({ image });
      return group;
    };
    const marked = mount("doc-marked", markedImage);
    const plain = mount("doc-plain", plainImage);

    const wrapper = new Konva.Group();
    layer.add(wrapper);
    marked.moveTo(wrapper);
    markFileUrlForUndo(wrapper);
    wrapper.destroy();
    plain.destroy();

    expect(markedImage.close).not.toHaveBeenCalled();
    expect(plainImage.close).toHaveBeenCalledTimes(1);
    expect(getParkedRasterCountForTesting()).toBe(1);
  });

  it("normal loads release their queue place before fetching annotations", async () => {
    vi.mocked(pdfToImage).mockImplementation(async () => ({
      image: makeMockBitmap(400, 300),
      rasterWidth: 400,
      rasterHeight: 300,
      injectedStyleEls: [],
      pdf: dummyPdf,
      unscaledPageWidth: 400,
      unscaledPageHeight: 300,
    }));
    const pendingAnnotations = () => new Promise<never[]>(() => undefined);
    const sheets = ["q-1", "q-2", "q-3"].map((externalId) => {
      const fileUrl = new FileURL(
        sheetConfig(externalId, { getAnnotationsFunc: vi.fn(pendingAnnotations) })
      );
      layer.add(fileUrl.shape as Konva.Group);
      return fileUrl;
    });

    await vi.waitFor(() =>
      expect(sheets.every((s) => (s.shape as Konva.Group).findOne(".pdf-content"))).toBe(true)
    );
    for (const sheet of sheets) sheet.shape.destroy();
  });
});
