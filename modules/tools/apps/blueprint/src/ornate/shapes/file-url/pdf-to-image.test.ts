import { beforeEach, describe, expect, it, vi } from "vitest";

const getDocumentMock = vi.fn();

// Worker initializer is a static import; stubbed to prevent loading external worker script.
vi.mock("@/utils/configurePdfWorker", () => ({
  configurePdfWorker: vi.fn(),
}));

// Third-party PDF parser; stubbed to simulate page rendering without full pdfjs runtime.
vi.mock("pdfjs-dist", () => ({
  getDocument: (...args: unknown[]) => getDocumentMock(...args),
}));

import { computeRenderScale, pdfRegionToImage, pdfToImage } from "./pdf-to-image";
import {
  RASTER_CONFIG,
  clampRasterWidth,
  getEffectiveDpr,
  initialCapForBackgroundFileCount,
} from "./raster-config";

describe("pdfToImage", () => {
  beforeEach(() => {
    getDocumentMock.mockReset();
    getDocumentMock.mockReturnValue({
      promise: Promise.resolve({
        getPage: vi.fn().mockResolvedValue({
          getViewport: vi.fn().mockReturnValue({ width: 100, height: 100 }),
          render: vi.fn().mockReturnValue({ promise: Promise.resolve() }),
          cleanup: vi.fn(),
        }),
        numPages: 1,
      }),
    });
  });

  it("passes a copy of ArrayBuffer to pdf.js so cached buffers are not detached", async () => {
    const buffer = new ArrayBuffer(8);
    new Uint8Array(buffer).set([1, 2, 3, 4, 5, 6, 7, 8]);

    await pdfToImage(buffer, 1, { targetRasterWidth: 2000 });

    expect(getDocumentMock.mock.calls[0][0]).toMatchObject({ disableFontFace: true });
    const { data } = getDocumentMock.mock.calls[0][0] as { data: Uint8Array };
    expect(data).toBeInstanceOf(Uint8Array);
    expect(data.buffer).not.toBe(buffer);

    expect(() => new Uint8Array(buffer)).not.toThrow();
    expect(new Uint8Array(buffer).byteLength).toBe(8);

    await expect(pdfToImage(buffer, 1, { targetRasterWidth: 2000 })).resolves.toMatchObject({
      image: expect.anything(),
      injectedStyleEls: [],
    });
  });

  it("returns injected head styles when pdf.js adds them during owned-document render", async () => {
    const buffer = new ArrayBuffer(4);
    getDocumentMock.mockReturnValue({
      promise: Promise.resolve({
        getPage: vi.fn().mockResolvedValue({
          getViewport: vi.fn().mockReturnValue({ width: 100, height: 100 }),
          render: vi.fn().mockImplementation(() => {
            const style = document.createElement("style");
            style.textContent = "@font-face { font-family: pdf-font; }";
            document.head.appendChild(style);
            return { promise: Promise.resolve() };
          }),
          cleanup: vi.fn(),
        }),
        numPages: 3,
        destroy: vi.fn(),
      }),
    });

    const result = await pdfToImage(buffer, 1, { targetRasterWidth: 2000 });
    expect(result.injectedStyleEls.length).toBe(1);
    expect(document.head.contains(result.injectedStyleEls[0])).toBe(true);
    result.injectedStyleEls.forEach((el) => el.remove());
  });

  it("scales down initial cap when many background files load", () => {
    expect(initialCapForBackgroundFileCount(1)).toBe(RASTER_CONFIG.INITIAL_CAP);
    expect(initialCapForBackgroundFileCount(18)).toBe(1200);
  });

  it("returns raster dimensions in the result", async () => {
    const getViewport = vi
      .fn()
      .mockReturnValueOnce({ width: 100, height: 50 })
      .mockReturnValueOnce({ width: 2000, height: 1000 });
    getDocumentMock.mockReturnValue({
      promise: Promise.resolve({
        getPage: vi.fn().mockResolvedValue({
          getViewport,
          render: vi.fn().mockReturnValue({ promise: Promise.resolve() }),
          cleanup: vi.fn(),
        }),
        numPages: 1,
      }),
    });

    const result = await pdfToImage(new ArrayBuffer(4), 1, { targetRasterWidth: 2000 });
    expect(result.rasterWidth).toBe(2000);
    expect(result.rasterHeight).toBe(1000);
  });

  it("uses explicit targetRasterWidth when provided", async () => {
    const getViewport = vi
      .fn()
      .mockReturnValueOnce({ width: 100, height: 100 })
      .mockReturnValueOnce({ width: 5000, height: 5000 });
    getDocumentMock.mockReturnValue({
      promise: Promise.resolve({
        getPage: vi.fn().mockResolvedValue({
          getViewport,
          render: vi.fn().mockReturnValue({ promise: Promise.resolve() }),
          cleanup: vi.fn(),
        }),
        numPages: 1,
      }),
    });

    await pdfToImage(new ArrayBuffer(4), 1, { targetRasterWidth: 5000 });

    expect(getViewport).toHaveBeenNthCalledWith(2, { scale: 50 });
  });

  it("clamps target raster width to the configured maximum", () => {
    expect(clampRasterWidth(12_000)).toBe(RASTER_CONFIG.MAX_RASTER_WIDTH);
    expect(clampRasterWidth(-5)).toBe(RASTER_CONFIG.MIN_RASTER_WIDTH);
  });

  it("caps effective dpr at configured max", () => {
    const original = window.devicePixelRatio;
    Object.defineProperty(window, "devicePixelRatio", {
      configurable: true,
      value: 3,
    });
    expect(getEffectiveDpr()).toBe(RASTER_CONFIG.MAX_DPR);
    Object.defineProperty(window, "devicePixelRatio", {
      configurable: true,
      value: original,
    });
  });

  it("keeps scale at 1 when the page is already wider than target", async () => {
    const render = vi.fn().mockReturnValue({ promise: Promise.resolve() });
    const getViewport = vi
      .fn()
      .mockReturnValueOnce({ width: 4000, height: 2000 })
      .mockReturnValueOnce({ width: 4000, height: 2000 });
    getDocumentMock.mockReturnValue({
      promise: Promise.resolve({
        getPage: vi.fn().mockResolvedValue({
          getViewport,
          render,
          cleanup: vi.fn(),
        }),
        numPages: 1,
      }),
    });

    await pdfToImage(new ArrayBuffer(4), 1, { targetRasterWidth: 2000 });

    expect(getViewport).toHaveBeenNthCalledWith(1, { scale: 1 });
    expect(getViewport).toHaveBeenNthCalledWith(2, { scale: 1 });
    expect(render).toHaveBeenCalled();
  });

  it("does not collect injected styles when rendering from an existing PDFDocumentProxy", async () => {
    const proxy = {
      getPage: vi.fn().mockResolvedValue({
        getViewport: vi.fn().mockReturnValue({ width: 100, height: 100 }),
        render: vi.fn().mockImplementation(() => {
          const style = document.createElement("style");
          document.head.appendChild(style);
          return { promise: Promise.resolve() };
        }),
        cleanup: vi.fn(),
      }),
      numPages: 2,
    };

    const result = await pdfToImage(proxy as never, 1, { targetRasterWidth: 2000 });
    expect(result.injectedStyleEls).toEqual([]);
    expect(getDocumentMock).not.toHaveBeenCalled();
    document.head.querySelectorAll("style").forEach((el) => {
      if (!el.hasAttribute("data-test")) el.remove();
    });
  });

  it("computeRenderScale respects a custom maxPixels budget", () => {
    const scale = computeRenderScale(1000, 1000, 10000, 20000, 1_000_000);
    expect(scale * 1000 * scale * 1000).toBeLessThanOrEqual(1_000_000 + 1);
  });

  it("pdfRegionToImage sizes canvas to region and applies offset transform", async () => {
    const render = vi.fn().mockReturnValue({ promise: Promise.resolve() });
    const getViewport = vi
      .fn()
      .mockReturnValueOnce({ width: 1000, height: 800 })
      .mockReturnValue({ width: 4000, height: 3200 });
    getDocumentMock.mockReturnValue({
      promise: Promise.resolve({
        getPage: vi.fn().mockResolvedValue({
          getViewport,
          render,
          cleanup: vi.fn(),
        }),
        numPages: 1,
      }),
    });

    const result = await pdfRegionToImage(new ArrayBuffer(4), 1, {
      regionUnscaled: { x: 100, y: 50, w: 200, h: 150 },
      targetRasterWidth: 4000,
    });

    expect(result.rasterWidth).toBeGreaterThan(0);
    expect(result.rasterHeight).toBeGreaterThan(0);
    expect(render).toHaveBeenCalledWith(
      expect.objectContaining({
        transform: expect.arrayContaining([-100 * result.scale, -50 * result.scale]),
      })
    );
  });
});
