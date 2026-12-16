import { createCanvas } from "canvas";
import Konva from "konva";
import { HitCanvas } from "konva/lib/Canvas";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { syncLinkedShapeLooks } from "@/Blueprint/utils/annotation-canvas";
import { createKonvaStage } from "@/test-utils/konva-mock";

import { Line } from "./line";
import { MIN_HIT_SCREEN_PX } from "./min-hit-area";
import { Rect } from "./rect";

/** A hit canvas backed by node-canvas: the happy-dom canvas stub can't be read back. */
function readableHitCanvas(width: number, height: number): HitCanvas {
  const spy = vi
    .spyOn(Konva.Util, "createCanvasElement")
    .mockImplementation(() => Object.assign(createCanvas(1, 1), { style: {} }) as never);
  try {
    return new HitCanvas({ width, height, pixelRatio: 1 });
  } finally {
    spy.mockRestore();
  }
}

describe("minimum hit area", () => {
  let layer: Konva.Layer;
  let stage: Konva.Stage;

  beforeEach(() => {
    ({ stage } = createKonvaStage());
    layer = new Konva.Layer();
    stage.add(layer);
    // 10% zoom: 1 canvas unit is a tenth of a screen pixel.
    stage.scale({ x: 0.1, y: 0.1 });
  });

  afterEach(() => {
    stage.destroy();
  });

  /** Whether a press at screen point (x, y) lands on `shape`, from its real hit pixels. */
  const hits = (shape: Konva.Shape, x: number, y: number) => {
    const canvas = readableHitCanvas(800, 600);
    shape.drawHit(canvas, undefined, true);
    return canvas.getContext().getImageData(x, y, 1, 1).data[3] > 0;
  };

  // A rectangle 1 unit tall at y = 1000..1001: 0.1 px tall on screen, at y = 100.
  const flatRect = (attrs: Record<string, unknown> = {}) => {
    const rect = new Rect({
      id: "flat",
      type: "RECT",
      x: 1000,
      y: 1000,
      width: 3000,
      height: 1,
      fill: "red",
      ...attrs,
    }).shape as Konva.Rect;
    layer.add(rect);
    return rect;
  };

  it("lets a press a few pixels off a 1-unit-tall rectangle pick it at low zoom", () => {
    const rect = flatRect();
    const halfMin = MIN_HIT_SCREEN_PX / 2;
    expect(hits(rect, 200, 100)).toBe(true);
    expect(hits(rect, 200, 100 + halfMin - 1)).toBe(true);
    expect(hits(rect, 200, 100 - halfMin + 1)).toBe(true);
    expect(hits(rect, 200, 100 + halfMin + 2)).toBe(false);
    // Along its length it reaches exactly as far as it did.
    expect(hits(rect, 98, 100)).toBe(false);
    expect(hits(rect, 402, 100)).toBe(false);
  });

  it("keeps the minimum hit area once the rectangle is linked to an asset", () => {
    const rect = flatRect({
      userGenerated: true,
      name: "drawing",
      coreAssetExternalId: "pump",
      coreAssetSpace: "space",
    });
    syncLinkedShapeLooks([rect]);
    expect(rect.attrs.hitFunc).toBeTypeOf("function");
    const halfMin = MIN_HIT_SCREEN_PX / 2;
    expect(hits(rect, 200, 100)).toBe(true);
    expect(hits(rect, 200, 100 + halfMin - 1)).toBe(true);
    expect(hits(rect, 200, 100 - halfMin + 1)).toBe(true);
    expect(hits(rect, 200, 100 + halfMin + 2)).toBe(false);
  });

  it("leaves a diagram annotation box on its own hit area", () => {
    const box = flatRect({ id: "ann-1-shape-doc", parentFileId: "doc", name: "drawing" });
    expect(hits(box, 200, 100)).toBe(true);
    expect(hits(box, 200, 100 + MIN_HIT_SCREEN_PX / 2 - 1)).toBe(false);
  });

  it("applies to a thin rectangle inside a document's drawings group", () => {
    const wrapper = new Konva.Group({ id: "drawings-doc", type: "GROUP", wrapsFileId: "doc" });
    layer.add(wrapper);
    const rect = flatRect({ groupId: "doc" });
    wrapper.add(rect);
    expect(hits(rect, 200, 102)).toBe(true);
  });

  it("keeps the exact hit area of a rectangle that is not thin", () => {
    const rect = flatRect({ height: 3000 });
    expect(hits(rect, 200, 200)).toBe(true);
    expect(hits(rect, 200, 98)).toBe(false);
    expect(hits(rect, 98, 200)).toBe(false);
  });

  it("does not change the hit area of diagram annotation boxes or other overlays", () => {
    const box = flatRect({ id: "ann-1-shape-doc", parentFileId: "doc", name: "drawing" });
    expect(hits(box, 200, 100)).toBe(true);
    expect(hits(box, 200, 102)).toBe(false);
    const tsBox = flatRect({ id: "ts", parentAssetShapeId: "pump" });
    expect(hits(tsBox, 200, 102)).toBe(false);
  });

  it("lets a custom hit function win", () => {
    const rect = flatRect({ hitFunc: () => undefined });
    expect(hits(rect, 200, 100)).toBe(false);
  });

  it("widens a thin line to the minimum without changing its stroke", () => {
    const line = new Line({
      id: "l",
      type: "LINE",
      points: [1000, 1000, 4000, 1000],
      stroke: "black",
      strokeWidth: 2,
    }).shape;
    layer.add(line);
    expect(hits(line, 200, 102)).toBe(true);
    expect(hits(line, 200, 106)).toBe(false);
    expect(line.strokeWidth()).toBe(2);
  });

  it("keeps a line that is already wide enough as it was", () => {
    const line = new Line({
      id: "wide",
      type: "LINE",
      points: [1000, 1000, 4000, 1000],
      stroke: "black",
      strokeWidth: 200,
    }).shape;
    layer.add(line);
    expect(hits(line, 200, 109)).toBe(true);
    expect(hits(line, 200, 112)).toBe(false);
  });

  it("follows the zoom: at 100% a 1-unit rectangle still gets the minimum in pixels", () => {
    stage.scale({ x: 1, y: 1 });
    const rect = flatRect({ x: 100, y: 100, width: 300 });
    expect(hits(rect, 200, 103)).toBe(true);
    expect(hits(rect, 200, 106)).toBe(false);
  });

  it("is never saved: no hit function shows up in the shape's data", () => {
    const rect = flatRect();
    const line = new Line({ id: "l2", type: "LINE", points: [0, 0, 10, 0], stroke: "black" }).shape;
    for (const node of [rect, line]) {
      expect(node.toObject().attrs).not.toHaveProperty("hitFunc");
      expect(JSON.stringify(node.toObject())).not.toContain("hitFunc");
    }
  });
});
