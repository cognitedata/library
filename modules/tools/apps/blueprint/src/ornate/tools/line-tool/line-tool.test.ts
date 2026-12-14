import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { LineTool } from "./line-tool";

function mouseEvent(
  target: { attrs?: Record<string, unknown> } = {},
  shiftKey = false
): KonvaEventObject<MouseEvent> {
  return {
    target: { attrs: target.attrs ?? {} },
    evt: { shiftKey } as MouseEvent,
  } as KonvaEventObject<MouseEvent>;
}

function mockOrnate(pointer: { x: number; y: number } | null = { x: 10, y: 20 }) {
  const container = document.createElement("div");
  const stage = new Konva.Stage({ container, width: 800, height: 600 });
  const layer = new Konva.Layer();
  stage.add(layer);

  const ornate = {
    stage,
    style: { stroke: "#123456", strokeWidth: 3 },
    addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
      for (const shape of shapes) layer.add(shape.shape as Konva.Shape);
    }),
    emitSaveEvent: vi.fn(),
    transformer: { nodes: vi.fn(() => []), setSelectedNodes: vi.fn() },
  } as unknown as CogniteOrnate;

  const getPointer = vi.spyOn(stage, "getRelativePointerPosition");
  getPointer.mockReturnValue(pointer);
  vi.spyOn(stage, "findOne").mockReturnValue(undefined);

  return { ornate, stage, getPointer };
}

describe("LineTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("starts a line on mouse down", () => {
    const { ornate } = mockOrnate();
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());

    expect(tool.isDrawing).toBe(true);
    expect(tool.newLine).not.toBeNull();
    expect(ornate.addShape).toHaveBeenCalledTimes(1);
    expect(tool.newLine?.shape.points()).toEqual([10, 20, 10, 20]);
  });

  it("does nothing when pointer position is unavailable", () => {
    const { ornate } = mockOrnate(null);
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    expect(tool.newLine).toBeNull();
  });

  it("updates freehand end point on mouse move", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 80, y: 90 });

    tool.onMouseMove(mouseEvent());

    expect(tool.newLine?.shape.points()).toEqual([10, 20, 80, 90]);
  });

  it("snaps to horizontal line when shift is held", () => {
    const { ornate, getPointer } = mockOrnate({ x: 0, y: 0 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 50, y: 40 });

    tool.onMouseMove(mouseEvent({}, true));

    expect(tool.newLine?.shape.points()).toEqual([0, 0, 50, 0]);
  });

  it("snaps to vertical line when shift is held and vertical delta dominates", () => {
    const { ornate, getPointer } = mockOrnate({ x: 0, y: 0 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 5, y: 90 });

    tool.onMouseMove(mouseEvent({}, true));

    expect(tool.newLine?.shape.points()).toEqual([0, 0, 0, 90]);
  });

  it("drag still commits on mouseup", () => {
    const { ornate, getPointer } = mockOrnate();
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseUp();
    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(ornate.emitSaveEvent).toHaveBeenCalledWith({ history: HISTORY_LABELS.drawLine });
  });

  it("click smaller than 4 screen px stays in await phase awaiting end point", () => {
    const { ornate } = mockOrnate();
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();
    expect(tool.newLine).not.toBeNull();
    expect(tool.isDrawing).toBe(true);
    expect(tool.isDragging).toBe(false);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("click, move, click commits once with history label and selection", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();
    expect(tool.isDrawing).toBe(true);

    getPointer.mockReturnValue({ x: 80, y: 90 });
    tool.onMouseMove(mouseEvent());

    tool.onMouseDown(mouseEvent());
    expect(tool.isDrawing).toBe(false);
    expect(tool.newLine).toBeNull();
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(ornate.emitSaveEvent).toHaveBeenCalledWith({ history: HISTORY_LABELS.drawLine });

    const { transformer } = ornate as unknown as {
      transformer: { setSelectedNodes: ReturnType<typeof vi.fn> };
    };
    expect(transformer.setSelectedNodes).toHaveBeenCalledTimes(1);
  });

  it("mouseup after the second click does nothing", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();

    getPointer.mockReturnValue({ x: 80, y: 90 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseDown(mouseEvent());
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);

    // Mouseup following the second click must not emit a second save or start a new line.
    tool.onMouseUp();
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(tool.newLine).toBeNull();
    expect(tool.isDrawing).toBe(false);
  });

  it("second click on the start point discards", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();
    expect(tool.isDrawing).toBe(true);

    // Second click at virtually the same position (< 4 screen px).
    getPointer.mockReturnValue({ x: 11, y: 21 });
    tool.onMouseDown(mouseEvent());

    expect(tool.newLine).toBeNull();
    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("Esc in await phase discards", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();
    expect(tool.isDrawing).toBe(true);

    getPointer.mockReturnValue({ x: 80, y: 90 });
    tool.onMouseMove(mouseEvent());

    tool.cancelDrawing();
    expect(tool.newLine).toBeNull();
    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("tool switch (onDestroy) discards in await phase", () => {
    const { ornate } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();
    expect(tool.isDrawing).toBe(true);

    tool.onDestroy();
    expect(tool.newLine).toBeNull();
    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("Shift snapping in await phase", () => {
    const { ornate, getPointer } = mockOrnate({ x: 0, y: 0 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    tool.onMouseUp();
    expect(tool.isDrawing).toBe(true);

    getPointer.mockReturnValue({ x: 50, y: 40 });
    tool.onMouseMove(mouseEvent({}, true));
    expect(tool.newLine?.shape.points()).toEqual([0, 0, 50, 0]);

    getPointer.mockReturnValue({ x: 5, y: 90 });
    tool.onMouseMove(mouseEvent({}, true));
    expect(tool.newLine?.shape.points()).toEqual([0, 0, 0, 90]);

    // Second click commits snapped line
    tool.onMouseDown(mouseEvent({}, true));
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(tool.isDrawing).toBe(false);
  });

  it("finishDrawing on Enter commits if line has length, discards if too small", () => {
    // Non-trivial length: commits
    const { ornate: ornate1, getPointer: getPointer1 } = mockOrnate({ x: 10, y: 20 });
    const tool1 = new LineTool(ornate1);
    tool1.onMouseDown(mouseEvent());
    tool1.onMouseUp();
    getPointer1.mockReturnValue({ x: 100, y: 100 });
    tool1.onMouseMove(mouseEvent());
    tool1.finishDrawing();
    expect(ornate1.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(tool1.isDrawing).toBe(false);

    // Trivial length: discards
    const { ornate: ornate2 } = mockOrnate({ x: 10, y: 20 });
    const tool2 = new LineTool(ornate2);
    tool2.onMouseDown(mouseEvent());
    tool2.onMouseUp();
    tool2.finishDrawing();
    expect(ornate2.emitSaveEvent).not.toHaveBeenCalled();
    expect(tool2.isDrawing).toBe(false);
  });

  it("selects the finished line so it can be moved or restyled", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 110, y: 90 });
    tool.onMouseMove(mouseEvent());
    const drawn = tool.newLine?.shape;
    tool.onMouseUp();

    const { transformer } = ornate as unknown as {
      transformer: { setSelectedNodes: ReturnType<typeof vi.fn> };
    };
    expect(transformer.setSelectedNodes).toHaveBeenCalledWith([drawn]);
  });

  it("does not save or select on a mouse up without a press", () => {
    const { ornate } = mockOrnate();
    new LineTool(ornate).onMouseUp();
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("marks line with preventSerialize while in-progress and clears it on commit", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    const lineShape = tool.newLine?.shape;
    expect(lineShape?.attrs.preventSerialize).toBe(true);

    // Click again to commit line
    getPointer.mockReturnValue({ x: 100, y: 120 });
    tool.onMouseDown(mouseEvent());

    expect(lineShape?.attrs.preventSerialize).toBeUndefined();
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("cancelDrawing drops in-progress line so it cannot leak into history", () => {
    const { ornate } = mockOrnate({ x: 10, y: 20 });
    const tool = new LineTool(ornate);
    tool.onMouseDown(mouseEvent());
    const lineShape = tool.newLine?.shape;
    expect(lineShape).toBeDefined();

    tool.cancelDrawing();
    expect(tool.newLine).toBeNull();
    expect(tool.isDrawing).toBe(false);
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });
});
