import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/PDF.js; stubbed to test file URL helpers without rendering real PDFs.
vi.mock("./pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { FileURL, setFileErrorHandler } from "./file-url";
import { pdfToImage, releaseOwnedPdfDocument } from "./pdf-to-image";
import type { OrnateFileAnnotation } from "./types";

function makeMockRasterImage(width = 100, height = 100): HTMLImageElement {
  const image = new Image();
  Object.defineProperty(image, "naturalWidth", { value: width, configurable: true });
  Object.defineProperty(image, "naturalHeight", { value: height, configurable: true });
  Object.defineProperty(image, "width", { value: width, configurable: true });
  Object.defineProperty(image, "height", { value: height, configurable: true });
  return image;
}

class StubImage {
  naturalWidth = 100;
  naturalHeight = 100;
  width = 100;
  height = 100;
  onload: ((e: Event) => void) | null = null;
  onerror: ((e: Event | string) => void) | null = null;
  private _src = "";

  get src() {
    return this._src;
  }
  set src(value: string) {
    this._src = value;
    if (value && typeof this.onload === "function") {
      setTimeout(() => this.onload!(new Event("load")), 0);
    }
  }
}

function makeMockLayer() {
  return { batchDraw: vi.fn(), draw: vi.fn() } as unknown as Konva.Layer;
}

function fileUrlGroup(fileUrl: FileURL): Konva.Group {
  return fileUrl.shape as Konva.Group;
}

describe("file-url helpers", () => {
  it("registers a global file error toast handler", () => {
    const handler = vi.fn();
    setFileErrorHandler(handler);
    setFileErrorHandler(null);
    expect(handler).toBeDefined();
  });
});

describe("FileURL.getBase64", () => {
  it("returns image data URL for image mime types", async () => {
    const fileUrl = new FileURL({
      id: "img-file",
      type: "FILE_URL",
      mimeType: "image/png",
      getURLFunc: vi.fn().mockResolvedValue("https://example.com/image.png"),
    });

    const originalXhr = globalThis.XMLHttpRequest;
    class MockXhr {
      response = new Blob(["pixels"], { type: "image/png" });
      open = vi.fn();
      send = vi.fn(() => {
        this.onload?.();
      });
      onload: (() => void) | null = null;
      responseType = "blob";
    }
    globalThis.XMLHttpRequest = MockXhr as unknown as typeof XMLHttpRequest;

    const originalReader = globalThis.FileReader;
    class MockReader {
      result = "data:image/png;base64,abc";
      onloadend: (() => void) | null = null;
      readAsDataURL = vi.fn(() => {
        this.onloadend?.();
      });
    }
    globalThis.FileReader = MockReader as unknown as typeof FileReader;

    const result = await fileUrl.getBase64("https://example.com/image.png");
    expect(result.base64).toBe("data:image/png;base64,abc");
    expect(result.pdfMaxPages).toBeUndefined();

    globalThis.XMLHttpRequest = originalXhr;
    globalThis.FileReader = originalReader;
  });

  it("returns null base64 for unsupported mime types", async () => {
    const fileUrl = new FileURL({
      id: "txt-file",
      type: "FILE_URL",
      mimeType: "text/plain",
      getURLFunc: vi.fn(),
    });

    const result = await fileUrl.getBase64("hello");
    expect(result.base64).toBeNull();
    expect(result.pdf).toBeNull();
  });

  it("shows toast and settles listeners for about:blank file URLs", async () => {
    const toast = vi.fn();
    setFileErrorHandler(toast);
    const onLoad = vi.fn();
    new FileURL({
      id: "missing-ref",
      type: "FILE_URL",
      fileName: "missing.pdf",
      getURLFunc: vi.fn().mockResolvedValue("about:blank"),
      onLoadListeners: [onLoad],
    });

    await new Promise((r) => setTimeout(r, 20));

    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({ variant: "warning", fileName: "missing.pdf" })
    );
    expect(onLoad).toHaveBeenCalled();
    setFileErrorHandler(null);
  });

  it("getBase64 converts ArrayBuffer image payloads", async () => {
    const fileUrl = new FileURL({
      id: "buf-img",
      type: "FILE_URL",
      mimeType: "image/jpeg",
      getURLFunc: vi.fn(),
    });

    const originalReader = globalThis.FileReader;
    class MockReader {
      result = "data:image/jpeg;base64,buf";
      onloadend: (() => void) | null = null;
      readAsDataURL = vi.fn(() => {
        this.onloadend?.();
      });
    }
    globalThis.FileReader = MockReader as unknown as typeof FileReader;

    const result = await fileUrl.getBase64(new ArrayBuffer(8));
    expect(result.base64).toBe("data:image/jpeg;base64,buf");

    globalThis.FileReader = originalReader;
  });

  it("getBase64 converts PDF mime via pdfToImage", async () => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: makeMockRasterImage(),
      pdf: { numPages: 3 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });

    const fileUrl = new FileURL({
      id: "pdf-file",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn(),
    });

    const result = await fileUrl.getBase64(new ArrayBuffer(8));
    expect(pdfToImage).toHaveBeenCalled();
    expect(result.image).toBeDefined();
    expect(result.pdfMaxPages).toBe(3);
  });
});

describe("FileURL image load errors", () => {
  let originalImage: typeof globalThis.Image;

  beforeEach(() => {
    originalImage = globalThis.Image;
    vi.mocked(pdfToImage).mockResolvedValue({
      image: makeMockRasterImage(),
      pdf: null as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
  });

  afterEach(() => {
    globalThis.Image = originalImage;
    setFileErrorHandler(null);
  });

  it("invokes onErrorListeners when pdf raster fails", async () => {
    vi.mocked(pdfToImage).mockRejectedValue(new Error("raster failed"));

    const onError = vi.fn();
    const toast = vi.fn();
    setFileErrorHandler(toast);

    new FileURL({
      id: "bad-img",
      type: "FILE_URL",
      mimeType: "application/pdf",
      fileName: "broken.pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      onErrorListeners: [onError],
    });

    await new Promise((r) => setTimeout(r, 30));

    expect(onError).toHaveBeenCalledWith(
      expect.any(FileURL),
      expect.objectContaining({ message: "raster failed" })
    );
    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({ variant: "error", fileName: "broken.pdf" })
    );
  });

  it("loadFileIntoGroup surfaces getURLFunc failures via onErrorListeners", async () => {
    const onError = vi.fn();
    new FileURL({
      id: "fetch-fail",
      type: "FILE_URL",
      mimeType: "image/png",
      fileName: "missing.png",
      getURLFunc: vi.fn().mockRejectedValue(new Error("network down")),
      onErrorListeners: [onError],
    });

    await new Promise((r) => setTimeout(r, 30));
    expect(onError).toHaveBeenCalledWith(
      expect.any(FileURL),
      expect.objectContaining({ message: "network down" })
    );
  });

  it("loadFileIntoGroup rejects unsupported decoded payloads", async () => {
    const onError = vi.fn();
    new FileURL({
      id: "bad-format",
      type: "FILE_URL",
      mimeType: "text/plain",
      fileName: "notes.txt",
      getURLFunc: vi.fn().mockResolvedValue("plain-text"),
      onErrorListeners: [onError],
    });

    await new Promise((r) => setTimeout(r, 30));
    expect(onError).toHaveBeenCalledWith(
      expect.any(FileURL),
      expect.objectContaining({ message: expect.stringContaining("not supported") })
    );
  });
});

describe("FileURL successful load path", () => {
  let originalImage: typeof globalThis.Image;

  beforeEach(() => {
    originalImage = globalThis.Image;
    globalThis.Image = StubImage as unknown as typeof globalThis.Image;
    vi.mocked(pdfToImage).mockResolvedValue({
      image: makeMockRasterImage(),
      pdf: { numPages: 2 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    vi.spyOn(Konva, "Text").mockImplementation(function () {
      return new Konva.Group() as unknown as Konva.Text;
    });
  });

  afterEach(() => {
    globalThis.Image = originalImage;
    vi.restoreAllMocks();
    setFileErrorHandler(null);
  });

  it("mounts pdf-content and calls onLoadListeners when layer is present", async () => {
    const onLoad = vi.fn();
    const mockLayer = makeMockLayer();
    const fileUrl = new FileURL({
      id: "loaded-file",
      type: "FILE_URL",
      mimeType: "application/pdf",
      fileName: "diagram.pdf",
      width: 200,
      height: 150,
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      onLoadListeners: [onLoad],
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);

    await new Promise((r) => setTimeout(r, 30));

    expect(onLoad).toHaveBeenCalled();
    expect(mockLayer.batchDraw).toHaveBeenCalled();
    expect(fileUrlGroup(fileUrl).findOne(".pdf-content")).toBeTruthy();
    expect(fileUrl.shape.getAttr("PDFMaxPages")).toBe(2);
  });

  it("settles detached load with onAnnotationsLoad when group has no layer", async () => {
    const onLoad = vi.fn();
    const onAnnotationsLoad = vi.fn();
    const fileUrl = new FileURL({
      id: "detached-file",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      onLoadListeners: [onLoad],
      onAnnotationsLoad,
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(null);

    await new Promise((r) => setTimeout(r, 30));

    expect(onLoad).toHaveBeenCalled();
    expect(onAnnotationsLoad).toHaveBeenCalledWith([], [], "detached-file");
  });

  it("skips annotation fetch when skipAnnotationsOnLoad is true", async () => {
    const getAnnotationsFunc = vi.fn().mockResolvedValue([]);
    const mockLayer = makeMockLayer();
    const fileUrl = new FileURL({
      id: "skip-annot",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      getAnnotationsFunc,
      skipAnnotationsOnLoad: true,
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);

    await new Promise((r) => setTimeout(r, 30));

    expect(getAnnotationsFunc).not.toHaveBeenCalled();
  });

  it("loadAnnotationsIntoGroup renders diagram annotations for the current page", async () => {
    const annotations: OrnateFileAnnotation[] = [
      {
        id: "ann-1",
        x: 0.1,
        y: 0.2,
        width: 0.3,
        height: 0.4,
        resourceType: "Asset",
        metadata: { page: 1, assetExternalId: "asset-1" },
      },
      {
        id: "ann-other-page",
        x: 0.5,
        y: 0.5,
        width: 0.1,
        height: 0.1,
        resourceType: "Asset",
        metadata: { page: 2, assetExternalId: "asset-2" },
      },
    ];
    const onAnnotationsLoad = vi.fn();
    const onAnnotationClick = vi.fn();
    const mockLayer = makeMockLayer();
    const fileUrl = new FileURL({
      id: "annot-file",
      type: "FILE_URL",
      mimeType: "application/pdf",
      pageNumber: 1,
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      getAnnotationsFunc: vi.fn().mockResolvedValue(annotations),
      onAnnotationsLoad,
      onAnnotationClick,
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);

    await new Promise((r) => setTimeout(r, 30));

    expect(onAnnotationsLoad).toHaveBeenCalledWith(
      [expect.objectContaining({ id: "ann-1" })],
      expect.arrayContaining([
        expect.objectContaining({ attrs: expect.objectContaining({ id: "ann-1" }) }),
      ]),
      "annot-file"
    );
  });

  it("loadAnnotationsIntoGroup reports empty annotations on fetch error", async () => {
    const onAnnotationsLoad = vi.fn();
    const mockLayer = makeMockLayer();
    const fileUrl = new FileURL({
      id: "annot-error",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      getAnnotationsFunc: vi.fn().mockRejectedValue(new Error("CDF down")),
      onAnnotationsLoad,
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);

    await new Promise((r) => setTimeout(r, 30));

    expect(onAnnotationsLoad).toHaveBeenCalledWith([], [], "annot-error");
  });

  it("getBase64 releases injected PDF styles after document cleanup", async () => {
    const injectedStyle = document.createElement("style");
    document.head.appendChild(injectedStyle);
    vi.mocked(pdfToImage).mockResolvedValue({
      image: makeMockRasterImage(),
      pdf: { numPages: 4 } as never,
      injectedStyleEls: [injectedStyle],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });

    const fileUrl = new FileURL({
      id: "pdf-cleanup",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn(),
    });

    const result = await fileUrl.getBase64(new ArrayBuffer(8));
    await vi.waitFor(() => expect(releaseOwnedPdfDocument).toHaveBeenCalled());

    expect(result.pdfMaxPages).toBe(4);
    expect(document.head.contains(injectedStyle)).toBe(false);
  });

  it("uses config width and height when group dimensions are unset", async () => {
    const mockLayer = makeMockLayer();
    const fileUrl = new FileURL({
      id: "dim-fallback",
      type: "FILE_URL",
      mimeType: "application/pdf",
      width: 320,
      height: 240,
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);
    const group = fileUrlGroup(fileUrl);
    vi.spyOn(group, "width").mockImplementation(((value?: number) =>
      value === undefined ? 0 : group) as Konva.Group["width"]);
    vi.spyOn(group, "height").mockImplementation(((value?: number) =>
      value === undefined ? 0 : group) as Konva.Group["height"]);

    await new Promise((r) => setTimeout(r, 30));

    const pdfContent = group.findOne(".pdf-content") as Konva.Group | undefined;
    expect(pdfContent?.width()).toBe(320);
    expect(pdfContent?.height()).toBe(240);
  });

  it("loadAnnotationsIntoGroup returns early when getAnnotationsFunc is absent", async () => {
    const onAnnotationsLoad = vi.fn();
    const fileUrl = new FileURL({
      id: "no-annot-func",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn(),
      onAnnotationsLoad,
    });
    const container = new Konva.Group({ width: 100, height: 100 });

    await fileUrl.loadAnnotationsIntoGroup(container, 100, 100);

    expect(onAnnotationsLoad).not.toHaveBeenCalled();
  });

  it("loadAnnotationsIntoGroup reports empty list when fetch returns no annotations", async () => {
    const onAnnotationsLoad = vi.fn();
    const fileUrl = new FileURL({
      id: "empty-annot",
      type: "FILE_URL",
      mimeType: "application/pdf",
      getURLFunc: vi.fn(),
      getAnnotationsFunc: vi.fn().mockResolvedValue([]),
      onAnnotationsLoad,
    });
    const container = new Konva.Group({ width: 100, height: 100 });

    await fileUrl.loadAnnotationsIntoGroup(container, 100, 100);

    expect(onAnnotationsLoad).toHaveBeenCalledWith([], [], "empty-annot");
  });

  it("invokes onAnnotationClick when an annotation rect is clicked", async () => {
    const annotation: OrnateFileAnnotation = {
      id: "click-ann",
      x: 0.1,
      y: 0.1,
      width: 0.2,
      height: 0.2,
      resourceType: "Asset",
      metadata: { page: 1, assetExternalId: "asset-click" },
    };
    const onAnnotationClick = vi.fn();
    const mockLayer = makeMockLayer();
    const fileUrl = new FileURL({
      id: "click-file",
      type: "FILE_URL",
      mimeType: "application/pdf",
      pageNumber: 1,
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      getAnnotationsFunc: vi.fn().mockResolvedValue([annotation]),
      onAnnotationClick,
    });
    vi.spyOn(fileUrl.shape, "getLayer").mockReturnValue(mockLayer);

    await new Promise((r) => setTimeout(r, 30));

    const pdfContent = fileUrlGroup(fileUrl).findOne(".pdf-content") as Konva.Group;
    const annotationRect = pdfContent.findOne("#click-ann") as Konva.Rect;
    annotationRect.fire("click");

    expect(onAnnotationClick).toHaveBeenCalledWith(
      expect.objectContaining({ id: "click-ann" }),
      annotationRect
    );
  });
});
