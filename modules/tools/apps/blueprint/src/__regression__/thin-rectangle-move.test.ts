import { createCanvas } from "canvas";
import Konva from "konva";
import { HitCanvas } from "konva/lib/Canvas";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "@/ornate/ornate";
import { MIN_DRAW_SHORT_SIDE_SCREEN_PX } from "@/ornate/tools/draw-utils";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

/**
 * Regression: "thin rectangle can be moved". The reported rectangle was 328 x 8 units, about
 * 204 x 5 px at the zoom used. Selected, the transformer's 11 px handles covered almost all of
 * it, so a press on it grabbed a handle and resized it: a 30,40 px drag left x alone and made it
 * 55 units tall. A rectangle 1 unit tall was also practically impossible to click.
 */

const ZOOM = 204 / 328;

describe("thin rectangle can be moved", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("thin-rect-host");
    ornate = new CogniteOrnate({ container: "#thin-rect-host" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  /** The reported rectangle, loaded the way a saved blueprint is, then selected. */
  const selectThinRect = (zoom = ZOOM) => {
    ornate.import([
      {
        className: "Rect",
        attrs: {
          id: "thin",
          type: "RECT",
          name: "drawing",
          userGenerated: true,
          x: 400,
          y: 300,
          width: 328,
          height: 8,
          fill: "rgba(0, 0, 0, 0.3)",
          stroke: "rgba(0, 0, 0, 0)",
          strokeWidth: 8,
        },
        children: [],
      },
    ] as never);
    ornate.stage.scale({ x: zoom, y: zoom });
    const rect = ornate.getNodeById("thin") as Konva.Rect;
    ornate.transformer.setSelectedNodes([rect] as never);
    return rect;
  };

  /** What a press at a screen point grabs: the topmost visible part of the transformer. */
  const grabbedAt = (point: { x: number; y: number }) =>
    [...ornate.transformer.getChildren()].reverse().find((part) => {
      if (!part.visible()) return false;
      const box = part.getClientRect();
      return (
        point.x >= box.x &&
        point.x <= box.x + box.width &&
        point.y >= box.y &&
        point.y <= box.y + box.height
      );
    });

  const mouse = (type: string, x: number, y: number) =>
    new MouseEvent(type, { clientX: x, clientY: y, buttons: type === "mouseup" ? 0 : 1 });

  it("a press anywhere on its body grabs the selection, never a resize handle", () => {
    const rect = selectThinRect();
    const body = rect.getClientRect({ skipStroke: true });
    const midY = body.y + body.height / 2;
    for (const x of [
      body.x + 2,
      body.x + body.width / 4,
      body.x + body.width / 2,
      body.x + body.width - 2,
    ]) {
      expect(grabbedAt({ x, y: midY })?.name()).toBe("back");
    }
    expect((ornate.transformer.findOne(".back") as Konva.Shape).draggable()).toBe(true);
  });

  it("dragging its body by 30,40 px moves it by 30,40 px and keeps its size", () => {
    const rect = selectThinRect();
    const body = rect.getClientRect({ skipStroke: true });
    const start = { x: body.x + body.width / 2, y: body.y + body.height / 2 };
    const back = grabbedAt(start) as Konva.Shape;

    ornate.stage.setPointersPositions(mouse("mousedown", start.x, start.y));
    back.startDrag();
    for (let step = 1; step <= 4; step++) {
      window.dispatchEvent(mouse("mousemove", start.x + 7.5 * step, start.y + 10 * step));
    }
    window.dispatchEvent(mouse("mouseup", start.x + 30, start.y + 40));

    expect(rect.x()).toBeCloseTo(400 + 30 / ZOOM, 0);
    expect(rect.y()).toBeCloseTo(300 + 40 / ZOOM, 0);
    expect(rect.width() * rect.scaleX()).toBeCloseTo(328, 5);
    expect(rect.height() * rect.scaleY()).toBeCloseTo(8, 5);
  });

  it("its end handles still resize it along its length", () => {
    const rect = selectThinRect();
    const before = rect.getClientRect();
    const handle = ornate.transformer.findOne(".middle-right") as Konva.Node;
    const start = handle.getAbsolutePosition();
    const pointer = { ...start };
    vi.spyOn(ornate.stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
    handle.fire("mousedown", { evt: new MouseEvent("mousedown") });
    pointer.x = start.x + 62;
    window.dispatchEvent(new MouseEvent("mousemove"));
    window.dispatchEvent(new MouseEvent("mouseup"));

    // On screen: the left end stays put, the right end follows the handle, the height is kept.
    const after = rect.getClientRect();
    expect(after.x).toBeCloseTo(before.x, 1);
    expect(after.width).toBeCloseTo(before.width + 62, 0);
    expect(after.height).toBeCloseTo(before.height, 5);
  });

  it("a normal-size selection keeps its handles on its edges, as before", () => {
    const rect = selectThinRect(4);
    expect(rect.getClientRect().height).toBeGreaterThan(60);
    expect(ornate.transformer.padding()).toBe(0);
  });

  it("a rectangle 1 unit tall can still be clicked at low zoom", () => {
    ornate.import([
      {
        className: "Rect",
        attrs: { id: "hair", type: "RECT", x: 1000, y: 1000, width: 3000, height: 1, fill: "red" },
        children: [],
      },
    ] as never);
    ornate.stage.scale({ x: 0.1, y: 0.1 });
    const rect = ornate.getNodeById("hair") as Konva.Rect;
    const spy = vi
      .spyOn(Konva.Util, "createCanvasElement")
      .mockImplementation(() => Object.assign(createCanvas(1, 1), { style: {} }) as never);
    const hit = new HitCanvas({ width: 1024, height: 768, pixelRatio: 1 });
    spy.mockRestore();
    rect.drawHit(hit, undefined, true);
    // The rectangle is at y = 100 on screen and a tenth of a pixel tall.
    expect(hit.getContext().getImageData(250, 103, 1, 1).data[3]).toBeGreaterThan(0);
  });

  it("a nearly flat drag no longer leaves a box thinner than the minimum", () => {
    ornate.stage.scale({ x: ZOOM, y: ZOOM });
    ornate.setActiveTool("RECT");
    const pointer = { x: 100, y: 100 };
    vi.spyOn(ornate.stage, "getRelativePointerPosition").mockImplementation(() => ({ ...pointer }));
    const press = { target: ornate.stage, evt: { button: 0, buttons: 1 } } as never;
    ornate.interactionHandler.onStageMouseDown(press);
    pointer.x = 428;
    pointer.y = 100.5;
    ornate.interactionHandler.onStageMouseMove(press);
    ornate.interactionHandler.onStageMouseUp(press);

    const drawn = ornate.transformer.nodes()[0] as Konva.Rect;
    expect(drawn.width()).toBe(328);
    expect(drawn.height() * ZOOM).toBeGreaterThanOrEqual(MIN_DRAW_SHORT_SIDE_SCREEN_PX);
  });
});
