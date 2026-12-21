import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  MAX_PARKED_ENTRIES,
  PARKED_RASTER_TTL_MS,
  buildParkedRasterKey,
  clearParkedRasters,
  getParkedRasterCountForTesting,
  parkRaster,
  takeParkedRaster,
} from "./parked-raster-cache";

class MockImageBitmap {
  close = vi.fn();
  constructor(
    public width = 100,
    public height = 100
  ) {}
}

describe("parked-raster-cache", () => {
  beforeEach(() => {
    clearParkedRasters();
    vi.stubGlobal("ImageBitmap", MockImageBitmap);
  });

  afterEach(() => {
    clearParkedRasters();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("evicts and closes the oldest bitmap when exceeding MAX_PARKED_ENTRIES", () => {
    const bitmaps = Array.from({ length: MAX_PARKED_ENTRIES + 1 }, () => new MockImageBitmap());
    for (let i = 0; i < bitmaps.length; i++) {
      parkRaster(buildParkedRasterKey("space", `file-${i}`, 1), {
        image: bitmaps[i] as unknown as CanvasImageSource,
        rasterWidth: 100,
        rasterHeight: 100,
        pageUnscaledW: 100,
        pageUnscaledH: 100,
        pdfMaxPages: 1,
      });
    }
    expect(getParkedRasterCountForTesting()).toBe(MAX_PARKED_ENTRIES);
    expect(bitmaps[0].close).toHaveBeenCalledTimes(1);
    expect(takeParkedRaster(buildParkedRasterKey("space", "file-0", 1))).toBeNull();
  });

  it("expires entries after PARKED_RASTER_TTL_MS", () => {
    vi.useFakeTimers();
    const bmp = new MockImageBitmap();
    const key = buildParkedRasterKey("space", "ttl-file", 1);
    parkRaster(key, {
      image: bmp as unknown as CanvasImageSource,
      rasterWidth: 100,
      rasterHeight: 100,
      pageUnscaledW: 100,
      pageUnscaledH: 100,
      pdfMaxPages: 1,
    });
    vi.advanceTimersByTime(PARKED_RASTER_TTL_MS + 1);
    expect(takeParkedRaster(key)).toBeNull();
    expect(bmp.close).toHaveBeenCalledTimes(1);
  });
});
