import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { CogniteOrnate } from "../../ornate";
import { CircleTool } from "./circle-tool";

function mouseEvent(
  target: { attrs?: Record<string, unknown> } = {}
): KonvaEventObject<MouseEvent> {
  return { target } as KonvaEventObject<MouseEvent>;
}

function mockOrnate(pointer: { x: number; y: number } | null = { x: 50, y: 60 }) {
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
    style: { fill: "#abcdef", stroke: "#112233", strokeWidth: 4 },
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

describe("CircleTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("starts a circle on mouse down and adds it to the canvas", () => {
    const { ornate } = mockOrnate();
    const tool = new CircleTool(ornate);

    tool.onMouseDown(mouseEvent());

    expect(tool.isDrawing).toBe(true);
    expect(tool.newCircle).not.toBeNull();
    expect(ornate.addShape).toHaveBeenCalledTimes(1);
    expect(tool.newCircle?.shape.x()).toBe(50);
    expect(tool.newCircle?.shape.y()).toBe(60);
    expect((tool.newCircle?.shape as Konva.Circle).fill()).toBe("#abcdef");
  });

  it("does nothing on mouse down when pointer position is unavailable", () => {
    const { ornate } = mockOrnate(null);
    const tool = new CircleTool(ornate);

    tool.onMouseDown(mouseEvent());

    expect(tool.newCircle).toBeNull();
    expect(ornate.addShape).not.toHaveBeenCalled();
  });

  it("grows the circle while drawing toward the pointer", () => {
    const { ornate, stage } = mockOrnate({ x: 50, y: 60 });
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());
    const widthBefore = tool.newCircle?.shape.width() ?? 0;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 120, y: 140 });
    tool.onMouseMove();

    expect(tool.newCircle?.shape.width()).toBeGreaterThan(widthBefore);
    expect(tool.newCircle?.shape.height()).toBeGreaterThan(widthBefore);
  });

  const box = (tool: CircleTool) => {
    const r = tool.newCircle?.shape.getClientRect({ skipStroke: true, skipShadow: true });
    return r && { left: r.x, top: r.y, right: r.x + r.width, bottom: r.y + r.height };
  };

  it.each([
    ["down-right", { x: 110, y: 100 }, { left: 50, top: 60, right: 110, bottom: 120 }],
    ["down-left", { x: 0, y: 70 }, { left: 0, top: 60, right: 50, bottom: 110 }],
    ["up-right", { x: 60, y: 0 }, { left: 50, top: 0, right: 110, bottom: 60 }],
    ["up-left", { x: 40, y: 55 }, { left: 40, top: 50, right: 50, bottom: 60 }],
  ])("fills a square box pinned at the pressed corner, dragging %s", (_n, pointer, expected) => {
    const { ornate, stage } = mockOrnate({ x: 50, y: 60 });
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue(pointer);
    tool.onMouseMove();

    expect(box(tool)).toEqual(expected);
    expect(tool.newCircle?.shape.offsetX()).toBe(0);
  });

  it("shows no resize box while dragging and selects the circle only when done", () => {
    const { ornate, stage, transformer } = mockOrnate({ x: 50, y: 60 });
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 120, y: 140 });
    tool.onMouseMove();
    expect(transformer.nodes).not.toHaveBeenCalledWith([tool.newCircle?.shape]);
    expect(transformer.show).not.toHaveBeenCalled();
    expect(transformer.setSelectedNodes).not.toHaveBeenCalled();

    tool.onMouseUp();

    expect(transformer.setSelectedNodes).toHaveBeenLastCalledWith([tool.newCircle?.shape]);
  });

  it("keeps a chosen outline of None (0)", () => {
    const { ornate } = mockOrnate();
    (ornate as { style?: unknown }).style = { strokeWidth: 0 };
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());

    const shape = tool.newCircle?.shape as Konva.Shape;
    expect(shape.strokeWidth()).toBe(0);
    expect(shape.hasFill()).toBe(true);
  });

  it("finishes drawing and emits save on mouse up", () => {
    const { ornate, stage } = mockOrnate();
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 90, y: 90 });
    tool.onMouseMove();

    tool.onMouseUp();

    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("discards a click smaller than 4 screen px: no shape, no save", () => {
    const { ornate } = mockOrnate();
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());

    tool.onMouseUp();

    expect(tool.newCircle).toBeNull();
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("leaves resize to the transformer: a resized circle keeps its position", () => {
    const { ornate, stage } = mockOrnate({ x: 50, y: 60 });
    const tool = new CircleTool(ornate);
    tool.onMouseDown(mouseEvent());
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 110, y: 120 });
    tool.onMouseMove();
    tool.onMouseUp();

    const shape = tool.newCircle?.shape as Konva.Circle;
    const before = { x: shape.x(), y: shape.y() };
    shape.scaleX(2);
    shape.fire("transformend");

    expect({ x: shape.x(), y: shape.y() }).toEqual(before);
  });
});
