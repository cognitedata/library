import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  type ViewportWorldRect,
  computeCrispRasterWidth,
  computeFastRasterWidth,
  registerFileUrlRasterController,
  scheduleDwellCrispUpgrade,
  unregisterFileUrlRasterController,
  updateCrispRastersForViewport,
  updateFileUrlRastersForViewport,
} from "./file-url-raster";
import { RASTER_CONFIG } from "./raster-config";

const defaultViewport: ViewportWorldRect = { x: 0, y: 0, w: 2000, h: 2000 };

describe("file-url-raster", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    unregisterFileUrlRasterController("shape-1");
    vi.useRealTimers();
  });

  it("requests fast render when zoom changes beyond hysteresis", () => {
    const renderAtScale = vi.fn().mockResolvedValue(undefined);
    registerFileUrlRasterController({
      shapeId: "shape-1",
      displayW: 1000,
      displayH: 800,
      currentRasterWidth: 1200,
      isPdf: true,
      renderAtScale,
    });

    updateFileUrlRastersForViewport(
      4,
      [{ id: "shape-1", x: 0, y: 0, w: 1000, h: 800 }],
      defaultViewport
    );

    expect(renderAtScale).toHaveBeenCalledWith(
      computeFastRasterWidth(1000, 4),
      RASTER_CONFIG.MAX_RASTER_WIDTH
    );
  });

  it("does not re-render at held scale when current matches crisp target (pan no-op)", () => {
    const renderAtScale = vi.fn().mockResolvedValue(undefined);
    const stageScale = 2;
    const crispWidth = computeCrispRasterWidth(1000, stageScale);
    registerFileUrlRasterController({
      shapeId: "shape-1",
      displayW: 1000,
      displayH: 800,
      currentRasterWidth: crispWidth,
      isPdf: true,
      renderAtScale,
    });

    updateFileUrlRastersForViewport(
      stageScale,
      [{ id: "shape-1", x: 0, y: 0, w: 1000, h: 800 }],
      defaultViewport
    );

    expect(renderAtScale).not.toHaveBeenCalled();
  });

  it("downgrades to crisp width (not fast) when zoomed out with oversized raster", () => {
    const renderAtScale = vi.fn().mockResolvedValue(undefined);
    registerFileUrlRasterController({
      shapeId: "shape-1",
      displayW: 1000,
      displayH: 800,
      currentRasterWidth: 6000,
      isPdf: true,
      renderAtScale,
    });

    updateFileUrlRastersForViewport(
      0.5,
      [{ id: "shape-1", x: 0, y: 0, w: 1000, h: 800 }],
      defaultViewport
    );

    expect(renderAtScale).toHaveBeenCalledWith(
      computeCrispRasterWidth(1000, 0.5),
      RASTER_CONFIG.MAX_CRISP_RASTER_WIDTH
    );
    expect(renderAtScale).not.toHaveBeenCalledWith(
      computeFastRasterWidth(1000, 0.5),
      RASTER_CONFIG.MAX_RASTER_WIDTH
    );
  });

  it("fast pass calls hideDetailIfViewportEscaped", () => {
    const hideDetailIfViewportEscaped = vi.fn();
    registerFileUrlRasterController({
      shapeId: "shape-1",
      displayW: 1000,
      displayH: 800,
      currentRasterWidth: 4000,
      isPdf: true,
      renderAtScale: vi.fn(),
      hideDetailIfViewportEscaped,
    });

    updateFileUrlRastersForViewport(
      2,
      [{ id: "shape-1", x: 0, y: 0, w: 1000, h: 800 }],
      defaultViewport
    );

    expect(hideDetailIfViewportEscaped).toHaveBeenCalledWith(defaultViewport);
  });

  it("runs crisp upgrade after dwell and calls renderDetail", async () => {
    const renderAtScale = vi.fn().mockResolvedValue(undefined);
    const renderDetail = vi.fn().mockResolvedValue(undefined);
    registerFileUrlRasterController({
      shapeId: "shape-1",
      displayW: 1000,
      displayH: 800,
      currentRasterWidth: 2000,
      isPdf: true,
      renderAtScale,
      renderDetail,
    });

    scheduleDwellCrispUpgrade(2, [{ id: "shape-1", x: 0, y: 0, w: 1000, h: 800 }], defaultViewport);
    vi.advanceTimersByTime(RASTER_CONFIG.DWELL_MS);
    await Promise.resolve();

    expect(renderAtScale).toHaveBeenCalledWith(
      computeCrispRasterWidth(1000, 2),
      RASTER_CONFIG.MAX_CRISP_RASTER_WIDTH
    );
    expect(renderDetail).toHaveBeenCalledWith(defaultViewport, 2);
  });

  it("crisp pass calls renderDetail for visible pdf nodes", async () => {
    const renderDetail = vi.fn().mockResolvedValue(undefined);
    registerFileUrlRasterController({
      shapeId: "shape-1",
      displayW: 1000,
      displayH: 800,
      currentRasterWidth: computeCrispRasterWidth(1000, 4),
      isPdf: true,
      renderAtScale: vi.fn(),
      renderDetail,
    });

    updateCrispRastersForViewport(
      4,
      [{ id: "shape-1", x: 0, y: 0, w: 1000, h: 800 }],
      defaultViewport
    );
    await Promise.resolve();

    expect(renderDetail).toHaveBeenCalledWith(defaultViewport, 4);
  });

  it("crisp pass requests higher resolution than fast pass at same scale", () => {
    const fast = computeFastRasterWidth(1000, 2);
    const crisp = computeCrispRasterWidth(1000, 2);
    expect(crisp).toBeGreaterThan(fast);
  });
});
