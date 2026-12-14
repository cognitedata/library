// Bug: a selection's outline did not touch the outermost painted edge. A stroke that keeps its
// screen width (annotations, linked shapes) was measured in the shape's own units, so the box sat
// inside it zoomed out and floated off it zoomed in; a group's children lost their strokes; a
// multi-selection was one big box instead of one flush box per element. Sheets were already right
// and must stay exactly on their own rect.
import { createMockOrnateViewer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { describe, expect, it } from "vitest";

import type { OrnateTransformer } from "@/ornate/ornate-transformer";

const strokedRect = (id: string, x: number, y: number) =>
  new Konva.Rect({
    id,
    type: "RECT",
    x,
    y,
    width: 50,
    height: 50,
    stroke: "red",
    strokeWidth: 4,
    strokeScaleEnabled: false,
  });

function outlineBounds(transformer: OrnateTransformer) {
  const toAbsolute = (transformer.findOne(".back") as Konva.Shape).getAbsoluteTransform();
  return transformer.selectionOutlines().map((corners) => {
    const points = corners.map((c) => toAbsolute.point(c));
    const xs = points.map((p) => p.x);
    const ys = points.map((p) => p.y);
    return {
      left: Math.min(...xs),
      right: Math.max(...xs),
      top: Math.min(...ys),
      bottom: Math.max(...ys),
    };
  });
}

describe("selection outline touches the outermost painted edge", () => {
  it("boxes a single shape with a non-scaling stroke flush at any zoom", () => {
    for (const zoom of [0.25, 2]) {
      const { mainLayer, stage, transformer } = createMockOrnateViewer();
      stage.scale({ x: zoom, y: zoom });
      const shape = strokedRect("single", 100, 100);
      mainLayer.add(shape);
      transformer.setSelectedNodes([shape] as never);
      expect(transformer.x(), `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2, 3);
      expect(transformer.width(), `zoom ${zoom}`).toBeCloseTo(50 * zoom + 4, 3);
    }
  });

  it("outlines each element of a multi-selection flush, after a zoom too", () => {
    const { mainLayer, stage, transformer } = createMockOrnateViewer();
    const a = strokedRect("a", 100, 100);
    const b = strokedRect("b", 400, 300);
    mainLayer.add(a);
    mainLayer.add(b);
    transformer.setSelectedNodes([a, b] as never);
    for (const zoom of [1, 0.25]) {
      stage.scale({ x: zoom, y: zoom });
      const [boxA, boxB] = outlineBounds(transformer);
      expect(boxA.left, `zoom ${zoom}`).toBeCloseTo(100 * zoom - 2, 3);
      expect(boxA.right - boxA.left, `zoom ${zoom}`).toBeCloseTo(50 * zoom + 4, 3);
      expect(boxB.top, `zoom ${zoom}`).toBeCloseTo(300 * zoom - 2, 3);
      expect(boxB.bottom - boxB.top, `zoom ${zoom}`).toBeCloseTo(50 * zoom + 4, 3);
    }
  });

  it("includes a group's child strokes in both the single box and the outlines", () => {
    const { mainLayer, stage, transformer } = createMockOrnateViewer();
    stage.scale({ x: 0.5, y: 0.5 });
    const group = new Konva.Group({ id: "grp", type: "GROUP", x: 100, y: 100 });
    group.add(
      new Konva.Rect({
        width: 50,
        height: 50,
        stroke: "red",
        strokeWidth: 10,
        strokeScaleEnabled: false,
      })
    );
    const other = new Konva.Rect({ id: "o", type: "RECT", x: 500, y: 500, width: 50, height: 50 });
    mainLayer.add(group);
    mainLayer.add(other);
    transformer.setSelectedNodes([group] as never);
    expect(transformer.x()).toBeCloseTo(50 - 5, 3);
    expect(transformer.width()).toBeCloseTo(25 + 10, 3);
    transformer.setSelectedNodes([group, other] as never);
    const [box] = outlineBounds(transformer);
    expect(box.left).toBeCloseTo(45, 3);
    expect(box.right - box.left).toBeCloseTo(35, 3);
  });

  it("leaves a sheet exactly on its own rect", () => {
    const { mainLayer, stage, transformer } = createMockOrnateViewer();
    stage.scale({ x: 0.5, y: 0.5 });
    const sheet = new Konva.Group({ id: "s", type: "FILE_URL", name: "FILE_URL", x: 40, y: 60 });
    sheet.add(new Konva.Rect({ width: 300, height: 200, fill: "white" }));
    const other = new Konva.Rect({ id: "o2", type: "RECT", x: 900, y: 900, width: 50, height: 50 });
    mainLayer.add(sheet);
    mainLayer.add(other);
    transformer.setSelectedNodes([sheet] as never);
    expect([transformer.x(), transformer.y(), transformer.width(), transformer.height()]).toEqual([
      20, 30, 150, 100,
    ]);
    transformer.setSelectedNodes([sheet, other] as never);
    expect(outlineBounds(transformer)[0]).toEqual({ left: 20, top: 30, right: 170, bottom: 130 });
  });
});
