import { describe, expect, it } from "vitest";

import {
  RASTER_CONFIG,
  computeDetailRasterWidth,
  computeTargetRasterWidth,
  shouldRerenderRaster,
} from "./raster-config";

describe("raster-config", () => {
  it("computes fast target from display size and scale", () => {
    const target = computeTargetRasterWidth(1000, 2, RASTER_CONFIG.QUALITY_FAST);
    expect(target).toBeGreaterThanOrEqual(RASTER_CONFIG.MIN_RASTER_WIDTH);
    expect(target).toBeLessThanOrEqual(RASTER_CONFIG.MAX_RASTER_WIDTH);
  });

  it("honors explicit dpr in computeTargetRasterWidth", () => {
    const withDpr2 = computeTargetRasterWidth(1000, 1, 1, RASTER_CONFIG.MAX_RASTER_WIDTH, 2);
    const withDpr1 = computeTargetRasterWidth(1000, 1, 1, RASTER_CONFIG.MAX_RASTER_WIDTH, 1);
    expect(withDpr2).toBeGreaterThan(withDpr1);
  });

  it("grows detail raster width with zoom until DETAIL_MAX_RASTER_WIDTH", () => {
    const lowZoom = computeDetailRasterWidth(200, 2);
    const highZoom = computeDetailRasterWidth(200, 8);
    expect(highZoom).toBeGreaterThan(lowZoom);
    expect(highZoom).toBeLessThanOrEqual(RASTER_CONFIG.DETAIL_MAX_RASTER_WIDTH);
  });

  it("skips re-render when delta is below threshold", () => {
    expect(shouldRerenderRaster(2000, 2100)).toBe(false);
    expect(shouldRerenderRaster(2000, 2600)).toBe(true);
  });

  it("upgrades when under-resolved beyond RERENDER_UPGRADE_DELTA", () => {
    expect(shouldRerenderRaster(2000, 2300)).toBe(true);
  });

  it("keeps over-resolved raster within RERENDER_DELTA band", () => {
    expect(shouldRerenderRaster(2400, 2000)).toBe(false);
  });

  it("downgrades when over-resolved beyond RERENDER_DELTA", () => {
    expect(shouldRerenderRaster(3000, 2000)).toBe(true);
  });
});
