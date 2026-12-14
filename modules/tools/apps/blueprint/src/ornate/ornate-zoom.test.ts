import { describe, expect, it } from "vitest";

import { fitScaleForRect, unionZoomRects, zoomStageLocationForRect } from "./ornate-zoom";

describe("zoomStageLocationForRect", () => {
  const viewport = { width: 1000, height: 800 };
  const rect = { x: 200, y: 100, width: 400, height: 300 };

  it("centers rect in viewport at scale 1", () => {
    const loc = zoomStageLocationForRect(rect, viewport, 1, "center");
    expect(loc).toEqual({ x: -400, y: -250 });
  });

  it("places rect top-left at padding with explicit scale", () => {
    const scale = 0.75;
    const padding = 48;
    const loc = zoomStageLocationForRect(rect, viewport, scale, "top-left", padding);
    // stage.x = scale * loc.x + viewport.width/2  =>  padding = stage.x + scale * rect.x
    const stageX = scale * loc.x + viewport.width / 2;
    const stageY = scale * loc.y + viewport.height / 2;
    expect(stageX + scale * rect.x).toBeCloseTo(padding);
    expect(stageY + scale * rect.y).toBeCloseTo(padding);
  });
});

describe("unionZoomRects", () => {
  it("returns undefined for no rects", () => {
    expect(unionZoomRects([])).toBeUndefined();
  });

  it("returns the rect itself for one rect", () => {
    const r = { x: 10, y: 20, width: 30, height: 40 };
    expect(unionZoomRects([r])).toEqual(r);
  });

  it("covers every rect, including negative coordinates", () => {
    expect(
      unionZoomRects([
        { x: 0, y: 0, width: 800, height: 600 },
        { x: 900, y: -100, width: 800, height: 600 },
        { x: -200, y: 700, width: 100, height: 100 },
      ])
    ).toEqual({ x: -200, y: -100, width: 1900, height: 900 });
  });
});

describe("fitScaleForRect", () => {
  const viewport = { width: 1000, height: 800 };

  it("limits by the tighter axis after padding", () => {
    // Available 900x700: width ratio 900/1800 = 0.5, height ratio 700/700 = 1.
    const scale = fitScaleForRect({ x: 0, y: 0, width: 1800, height: 700 }, viewport, 50, 0.05, 5);
    expect(scale).toBeCloseTo(0.5);
  });

  it("clamps to max for small content", () => {
    expect(fitScaleForRect({ x: 0, y: 0, width: 100, height: 100 }, viewport, 50, 0.05, 1)).toBe(1);
  });

  it("clamps to min for huge content", () => {
    expect(fitScaleForRect({ x: 0, y: 0, width: 1e7, height: 1e7 }, viewport, 50, 0.05, 1)).toBe(
      0.05
    );
  });

  it("returns max for zero-size content", () => {
    expect(fitScaleForRect({ x: 5, y: 5, width: 0, height: 0 }, viewport, 50, 0.05, 1)).toBe(1);
  });
});
