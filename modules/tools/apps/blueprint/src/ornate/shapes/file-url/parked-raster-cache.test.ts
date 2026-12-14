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
  width: number;
  height: number;
  close = vi.fn();

  constructor(width = 100, height = 100) {
    this.width = width;
    this.height = height;
  }
}

function makeMockBitmap(
  width = 100,
  height = 100
): CanvasImageSource & { close: ReturnType<typeof vi.fn> } {
  return new MockImageBitmap(width, height) as never;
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

  it("parking 6 then taking all 6 works, a 7th evicts the oldest", () => {
    const bitmaps = Array.from({ length: 7 }, (_, i) => makeMockBitmap(100 + i, 100 + i));

    // Park 6 items
    for (let i = 0; i < 6; i++) {
      const key = buildParkedRasterKey("space", `file-${i}`, 1);
      parkRaster(key, {
        image: bitmaps[i],
        rasterWidth: 100 + i,
        rasterHeight: 100 + i,
        pageUnscaledW: 100,
        pageUnscaledH: 100,
        pdfMaxPages: 1,
      });
    }

    expect(getParkedRasterCountForTesting()).toBe(6);
    expect(bitmaps[0].close).not.toHaveBeenCalled();

    // Park a 7th item — should evict the oldest (file-0)
    const key7 = buildParkedRasterKey("space", "file-6", 1);
    parkRaster(key7, {
      image: bitmaps[6],
      rasterWidth: 106,
      rasterHeight: 106,
      pageUnscaledW: 100,
      pageUnscaledH: 100,
      pdfMaxPages: 1,
    });

    expect(getParkedRasterCountForTesting()).toBe(MAX_PARKED_ENTRIES);
    // Oldest bitmap was evicted and closed
    expect(bitmaps[0].close).toHaveBeenCalledTimes(1);

    // Taking file-0 returns null
    expect(takeParkedRaster(buildParkedRasterKey("space", "file-0", 1))).toBeNull();

    // Taking files 1 through 6 succeeds and transfers ownership
    for (let i = 1; i <= 6; i++) {
      const taken = takeParkedRaster(buildParkedRasterKey("space", `file-${i}`, 1));
      expect(taken).not.toBeNull();
      expect(taken?.image).toBe(bitmaps[i]);
      expect(bitmaps[i].close).not.toHaveBeenCalled();
    }

    expect(getParkedRasterCountForTesting()).toBe(0);
  });

  it("eviction closes bitmaps", () => {
    const bitmap1 = makeMockBitmap();
    const bitmap2 = makeMockBitmap();

    parkRaster("key-1", {
      image: bitmap1,
      rasterWidth: 100,
      rasterHeight: 100,
      pageUnscaledW: 100,
      pageUnscaledH: 100,
      pdfMaxPages: 1,
    });

    // Re-parking the same key with a different bitmap should close the previous one
    parkRaster("key-1", {
      image: bitmap2,
      rasterWidth: 200,
      rasterHeight: 200,
      pageUnscaledW: 200,
      pageUnscaledH: 200,
      pdfMaxPages: 1,
    });

    expect(bitmap1.close).toHaveBeenCalledTimes(1);
    expect(bitmap2.close).not.toHaveBeenCalled();

    // clearParkedRasters closes all remaining
    clearParkedRasters();
    expect(bitmap2.close).toHaveBeenCalledTimes(1);
  });

  it("expiry after 10 min closes bitmap and returns null on take", () => {
    vi.useFakeTimers();
    const bitmap = makeMockBitmap();

    parkRaster("space:doc#1", {
      image: bitmap,
      rasterWidth: 500,
      rasterHeight: 500,
      pageUnscaledW: 500,
      pageUnscaledH: 500,
      pdfMaxPages: 2,
    });

    // Advance 9 minutes — still valid
    vi.advanceTimersByTime(9 * 60 * 1000);
    expect(bitmap.close).not.toHaveBeenCalled();

    // Advance past 10 minutes total
    vi.advanceTimersByTime(1 * 60 * 1000 + 1);

    const taken = takeParkedRaster("space:doc#1");
    expect(taken).toBeNull();
    expect(bitmap.close).toHaveBeenCalledTimes(1);
  });

  it("evicts expired entries when parking a new entry", () => {
    vi.useFakeTimers();
    const oldBitmap = makeMockBitmap();
    const newBitmap = makeMockBitmap();

    parkRaster("space:old#1", {
      image: oldBitmap,
      rasterWidth: 100,
      rasterHeight: 100,
      pageUnscaledW: 100,
      pageUnscaledH: 100,
      pdfMaxPages: 1,
    });

    // Fast-forward past 10 min
    vi.advanceTimersByTime(PARKED_RASTER_TTL_MS + 100);

    parkRaster("space:new#1", {
      image: newBitmap,
      rasterWidth: 100,
      rasterHeight: 100,
      pageUnscaledW: 100,
      pageUnscaledH: 100,
      pdfMaxPages: 1,
    });

    expect(oldBitmap.close).toHaveBeenCalledTimes(1);
    expect(newBitmap.close).not.toHaveBeenCalled();
    expect(getParkedRasterCountForTesting()).toBe(1);
  });
});
