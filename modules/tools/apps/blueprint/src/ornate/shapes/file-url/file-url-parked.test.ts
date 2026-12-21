import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("./pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { FileURL, markFileUrlForUndo } from "./file-url";
import {
  buildParkedRasterKey,
  clearParkedRasters,
  getParkedRasterCountForTesting,
  parkRaster,
  takeParkedRaster,
} from "./parked-raster-cache";
import { pdfToImage } from "./pdf-to-image";

class MockImageBitmap {
  close = vi.fn();
  constructor(
    public width = 200,
    public height = 200
  ) {}
}

describe("FileURL parked raster & destroy invariants", () => {
  let stage: Konva.Stage;
  let layer: Konva.Layer;
  let container: HTMLDivElement;

  beforeEach(() => {
    clearParkedRasters();
    vi.mocked(pdfToImage).mockReset();
    vi.stubGlobal("ImageBitmap", MockImageBitmap);
    container = document.createElement("div");
    document.body.appendChild(container);
    stage = new Konva.Stage({ container, width: 1000, height: 1000 });
    layer = new Konva.Layer();
    stage.add(layer);
  });

  afterEach(() => {
    stage.destroy();
    container.remove();
    clearParkedRasters();
    vi.unstubAllGlobals();
  });

  it("parks and retrieves raster entries by file key", () => {
    const key = buildParkedRasterKey("sp", "doc-1", 1);
    const bmp = new MockImageBitmap() as unknown as CanvasImageSource;
    parkRaster(key, {
      image: bmp,
      rasterWidth: 200,
      rasterHeight: 200,
      pageUnscaledW: 200,
      pageUnscaledH: 200,
      pdfMaxPages: 1,
    });
    expect(getParkedRasterCountForTesting()).toBe(1);
    expect(takeParkedRaster(key)?.image).toBe(bmp);
    expect(getParkedRasterCountForTesting()).toBe(0);
  });

  it("marks FileURL for undo without throwing", () => {
    const fileUrl = new FileURL({
      id: "doc-1",
      type: "FILE_URL",
      mimeType: "pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    layer.add(fileUrl.shape);
    expect(() => markFileUrlForUndo(fileUrl.shape)).not.toThrow();
  });
});
