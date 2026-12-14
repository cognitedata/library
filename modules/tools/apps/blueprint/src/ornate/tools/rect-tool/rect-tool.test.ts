import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { CogniteOrnate } from "../../ornate";
import { MIN_DRAW_SHORT_SIDE_SCREEN_PX } from "../draw-utils";
import { RectTool } from "./rect-tool";

function mouseEvent(
  target: { attrs?: Record<string, unknown> } = {}
): KonvaEventObject<MouseEvent> {
  return { target } as KonvaEventObject<MouseEvent>;
}

function mockOrnate(pointer: { x: number; y: number } | null = { x: 20, y: 30 }) {
  const container = document.createElement("div");
  const stage = new Konva.Stage({ container, width: 800, height: 600 });
  const layer = new Konva.Layer();
  stage.add(layer);

  let attached: Konva.Node[] = [];
  const transformer = {
    nodes: vi.fn((next?: Konva.Node[]) => {
      if (next) attached = next;
      return attached;
    }),
    show: vi.fn(),
    setSelectedNodes: vi.fn((next: Konva.Node[]) => {
      attached = next;
    }),
  };
  const ornate = {
    stage,
    transformer,
    style: undefined,
    addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
      for (const shape of shapes) {
        layer.add(shape.shape as Konva.Shape);
      }
    }),
    emitSaveEvent: vi.fn(),
  } as unknown as CogniteOrnate;

  vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue(pointer);
  vi.spyOn(stage, "findOne").mockReturnValue(undefined);

  return { ornate, stage, layer, transformer };
}

describe("RectTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("creates a rect on mouse down with default styling", () => {
    const { ornate } = mockOrnate();
    const tool = new RectTool(ornate);

    tool.onMouseDown(mouseEvent({ attrs: { groupId: "group-1" } }));

    expect(tool.isDrawing).toBe(true);
    expect(tool.newRect).not.toBeNull();
    expect(ornate.addShape).toHaveBeenCalledTimes(1);
    expect(tool.newRect?.shape.x()).toBe(20);
    expect(tool.newRect?.shape.y()).toBe(30);
    expect(tool.newRect?.shape.attrs.type).toBe("RECT");
  });

  it("skips creation when pointer position is missing", () => {
    const { ornate } = mockOrnate(null);
    const tool = new RectTool(ornate);

    tool.onMouseDown(mouseEvent());

    expect(tool.newRect).toBeNull();
    expect(ornate.addShape).not.toHaveBeenCalled();
  });

  it("ignores mouse move when drawing has not started", () => {
    const { ornate } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);

    tool.onMouseMove();

    expect(tool.newRect).toBeNull();
    expect(ornate.addShape).not.toHaveBeenCalled();
  });

  it("updates rect dimensions while dragging down-right", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 100, y: 90 });
    tool.onMouseMove();

    expect(tool.newRect?.shape.width()).toBe(80);
    expect(tool.newRect?.shape.height()).toBe(60);
  });

  const corners = (tool: RectTool) => {
    const r = tool.newRect?.shape.getClientRect({ skipStroke: true, skipShadow: true });
    return r && { left: r.x, top: r.y, right: r.x + r.width, bottom: r.y + r.height };
  };

  it.each([
    ["down-right", { x: 100, y: 90 }, { left: 20, top: 30, right: 100, bottom: 90 }],
    ["down-left", { x: 5, y: 90 }, { left: 5, top: 30, right: 20, bottom: 90 }],
    ["up-right", { x: 100, y: 10 }, { left: 20, top: 10, right: 100, bottom: 30 }],
    ["up-left", { x: 5, y: 10 }, { left: 5, top: 10, right: 20, bottom: 30 }],
  ])("pins the pressed corner and follows the pointer %s", (_name, pointer, expected) => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue(pointer);
    tool.onMouseMove();

    expect(corners(tool)).toEqual(expected);
    expect(tool.newRect?.shape.offsetX()).toBe(0);
    expect(tool.newRect?.shape.offsetY()).toBe(0);
  });

  it("holding Shift keeps the rect square, in the drag direction", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 0, y: 100 });
    tool.onMouseMove({ evt: { shiftKey: true } } as KonvaEventObject<MouseEvent>);

    expect(corners(tool)).toEqual({ left: -50, top: 30, right: 20, bottom: 100 });
  });

  it("shows no resize box while dragging and selects the shape only when done", () => {
    const { ornate, stage, transformer } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 80, y: 90 });
    tool.onMouseMove();
    expect(transformer.nodes).not.toHaveBeenCalledWith([tool.newRect?.shape]);
    expect(transformer.show).not.toHaveBeenCalled();
    expect(transformer.setSelectedNodes).not.toHaveBeenCalled();

    tool.onMouseUp();

    expect(transformer.setSelectedNodes).toHaveBeenLastCalledWith([tool.newRect?.shape]);
  });

  it("keeps a chosen outline of None (0) and stays hittable through its fill", () => {
    const { ornate } = mockOrnate();
    (ornate as { style?: unknown }).style = { strokeWidth: 0, fill: "rgba(0, 0, 0, 0)" };
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());

    const shape = tool.newRect?.shape as Konva.Shape;
    expect(shape.strokeWidth()).toBe(0);
    expect(shape.hasFill()).toBe(true);
  });

  it("a later resize keeps the top-left corner where it was (no offset jump)", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 100, y: 90 });
    tool.onMouseMove();
    tool.onMouseUp();

    const shape = tool.newRect?.shape as Konva.Rect;
    shape.scaleX(2);
    shape.fire("transformend");

    expect(shape.x()).toBe(20);
    expect(shape.y()).toBe(30);
    expect(shape.width()).toBe(160);
    expect(shape.offsetX()).toBe(0);
  });

  it("a resize of an earlier rect does not touch the rect being drawn now", () => {
    const { ornate } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    const first = tool.newRect?.shape as Konva.Rect;
    tool.onMouseDown(mouseEvent());
    const second = tool.newRect?.shape as Konva.Rect;
    first.scaleX(3);
    first.fire("transformend");
    expect(second.width()).toBe(1);
  });

  it("draws up and to the left of where the press started", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 10, y: 10 });
    tool.onMouseMove();

    expect(tool.newRect?.shape.x()).toBe(10);
    expect(tool.newRect?.shape.y()).toBe(10);
    expect(tool.newRect?.shape.width()).toBe(10);
    expect(tool.newRect?.shape.height()).toBe(20);
  });

  it("does not save when the mouse is released without a press", () => {
    const { ornate } = mockOrnate();
    new RectTool(ornate).onMouseUp();
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("ends drawing and emits save on mouse up", () => {
    const { ornate, stage } = mockOrnate();
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 80, y: 90 });
    tool.onMouseMove();

    tool.onMouseUp();

    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("discards a click smaller than 4 screen px: no shape, no save", () => {
    const { ornate, layer } = mockOrnate();
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    expect(layer.getChildren()).toHaveLength(1);

    tool.onMouseUp();

    expect(layer.getChildren()).toHaveLength(0);
    expect(tool.newRect).toBeNull();
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("measures the minimum size in screen pixels, not canvas units", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    stage.scale({ x: 4, y: 4 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    // 2 units at 4x zoom is 8 screen px: kept.
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 22, y: 32 });
    tool.onMouseMove();

    tool.onMouseUp();

    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("keeps a nearly flat rect at least the minimum thickness on screen", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    stage.scale({ x: 0.25, y: 0.25 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    // 380 units long but only 0.5 unit tall: 0.125 px on screen.
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 400, y: 30.5 });
    tool.onMouseMove();
    tool.onMouseUp();

    const shape = tool.newRect?.shape as Konva.Rect;
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(shape.width()).toBe(380);
    expect(shape.height() * 0.25).toBe(MIN_DRAW_SHORT_SIDE_SCREEN_PX);
    expect(shape.y()).toBe(30);
  });

  it("grows a too-thin rect away from the pressed corner", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 200, y: 29.5 });
    tool.onMouseMove();
    expect(corners(tool)).toEqual({ left: 20, top: 28, right: 200, bottom: 30 });
  });

  it("still discards an accidental click, however thin", () => {
    const { ornate, stage, layer } = mockOrnate({ x: 20, y: 30 });
    stage.scale({ x: 0.25, y: 0.25 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 22, y: 30 });
    tool.onMouseMove();
    tool.onMouseUp();
    expect(layer.getChildren()).toHaveLength(0);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("Esc cancels a rect that is being dragged out", () => {
    const { ornate, layer } = mockOrnate();
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());

    tool.cancelDrawing();

    expect(layer.getChildren()).toHaveLength(0);
    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("applies scaled dimensions on transformend", () => {
    const { ornate } = mockOrnate();
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());

    const shape = tool.newRect?.shape;
    expect(shape).toBeTruthy();
    shape?.width(50);
    shape?.height(20);
    shape?.scaleX(1.5);
    shape?.scaleY(2);
    shape?.fire("transformend");

    expect(tool.newRect?.shape.width()).toBe(75);
    expect(tool.newRect?.shape.height()).toBe(40);
    expect(tool.newRect?.shape.scaleX()).toBe(1);
    expect(tool.newRect?.shape.scaleY()).toBe(1);
  });

  it("ignores mouse move when drawing flag is false", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    const widthBefore = tool.newRect?.shape.width() ?? 0;
    tool.isDrawing = false;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 100, y: 90 });
    tool.onMouseMove();

    expect(tool.newRect?.shape.width()).toBe(widthBefore);
  });

  it("skips mouse move when pointer position is missing during draw", () => {
    const { ornate, stage } = mockOrnate({ x: 20, y: 30 });
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    const widthBefore = tool.newRect?.shape.width() ?? 0;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue(null);
    tool.onMouseMove();

    expect(tool.newRect?.shape.width()).toBe(widthBefore);
  });

  it("ignores transformend after the rect reference is cleared", () => {
    const { ornate } = mockOrnate();
    const tool = new RectTool(ornate);
    tool.onMouseDown(mouseEvent());
    const shape = tool.newRect?.shape;
    tool.newRect = null;

    shape?.fire("transformend");
    expect(shape?.width()).toBe(1);
  });
});
