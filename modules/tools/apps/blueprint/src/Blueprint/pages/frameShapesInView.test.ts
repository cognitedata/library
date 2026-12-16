import type { CogniteOrnate } from "@/ornate";
import { describe, expect, it, vi } from "vitest";
import { frameShapesInView } from "./frameShapesInView";

function viewer(
  scale: number,
  rects: Record<string, { x: number; y: number; w: number; h: number }>
) {
  const zoomTo = vi.fn();
  const stage = { width: () => 1000, height: () => 800, scaleX: () => scale };
  const getNodeById = (id: string) => {
    const r = rects[id];
    return r
      ? {
          attrs: { type: "RECT" },
          getClientRect: () => ({ x: r.x, y: r.y, width: r.w, height: r.h }),
        }
      : null;
  };
  return {
    v: { stage, getNodeById, zoomTo, constants: { SCALE_MIN: 0.05 } } as unknown as CogniteOrnate,
    zoomTo,
  };
}

describe("frameShapesInView", () => {
  it("centres on the union of the shapes at the current scale when they fit", () => {
    const { v, zoomTo } = viewer(1, {
      a: { x: 0, y: 0, w: 100, h: 100 },
      b: { x: 300, y: 100, w: 100, h: 100 },
    });
    frameShapesInView(v, ["a", "b"]);
    expect(zoomTo).toHaveBeenCalledWith({ x: -200, y: -100 }, { scale: 1 });
  });

  it("zooms out when the shapes don't fit", () => {
    const { v, zoomTo } = viewer(1, {
      a: { x: 0, y: 0, w: 100, h: 100 },
      b: { x: 3000, y: 0, w: 100, h: 100 },
    });
    frameShapesInView(v, ["a", "b"]);
    expect(zoomTo.mock.calls[0][1].scale).toBeLessThan(0.4);
  });

  it("does nothing when no shape is found", () => {
    const { v, zoomTo } = viewer(1, {});
    frameShapesInView(v, ["missing"]);
    expect(zoomTo).not.toHaveBeenCalled();
  });
});
