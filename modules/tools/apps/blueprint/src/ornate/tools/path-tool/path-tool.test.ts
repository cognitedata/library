import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { CogniteOrnate } from "../../ornate";
import { PathTool } from "./path-tool";

function mouseEvent(shiftKey = false): KonvaEventObject<MouseEvent> {
  return {
    target: { attrs: {}, id: () => "" },
    evt: { shiftKey } as MouseEvent,
  } as KonvaEventObject<MouseEvent>;
}

function mockOrnate(pointer: { x: number; y: number } | null = { x: 5, y: 10 }) {
  const container = document.createElement("div");
  const stage = new Konva.Stage({ container, width: 800, height: 600 });
  const layer = new Konva.Layer();
  stage.add(layer);

  const ornate = {
    stage,
    style: { stroke: "#000", strokeWidth: 4 },
    addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
      for (const shape of shapes) layer.add(shape.shape as Konva.Shape);
    }),
    emitSaveEvent: vi.fn(),
    transformer: { nodes: vi.fn(() => []), setSelectedNodes: vi.fn() },
  } as unknown as CogniteOrnate;

  const getPointer = vi.spyOn(stage, "getRelativePointerPosition");
  getPointer.mockReturnValue(pointer);
  vi.spyOn(stage, "findOne").mockReturnValue(undefined);

  return { ornate, getPointer };
}

describe("PathTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("starts a path on first mouse down", () => {
    const { ornate } = mockOrnate();
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    expect(tool.newLine).not.toBeNull();
    expect(ornate.addShape).toHaveBeenCalledTimes(1);
  });

  it("extends the path on subsequent mouse down clicks", () => {
    const { ornate, getPointer } = mockOrnate({ x: 5, y: 10 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 30, y: 40 });
    tool.onMouseDown(mouseEvent());
    expect(tool.newLine?.shape.points()).toEqual([5, 10, 5, 10, 30, 40]);
  });

  it("updates preview point while drawing", () => {
    const { ornate, getPointer } = mockOrnate({ x: 1, y: 2 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 50, y: 60 });
    tool.onMouseMove(mouseEvent());
    expect(tool.newLine?.shape.points().slice(-2)).toEqual([50, 60]);
  });

  it("closes the path when clicking near the previous anchor", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 40, y: 50 });
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 10.5, y: 20.5 });
    tool.onMouseDown(mouseEvent());
    expect(tool.newLine).toBeNull();
    expect(ornate.emitSaveEvent).toHaveBeenCalled();
  });

  it("finishes on a click within 8 screen px of the last point (not 2)", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseDown(mouseEvent());
    // 6 units away at 1x zoom is inside the 8px radius.
    getPointer.mockReturnValue({ x: 104, y: 105 });
    tool.onMouseDown(mouseEvent());
    expect(tool.newLine).toBeNull();
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("measures the finish radius in screen pixels", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    ornate.stage.scale({ x: 4, y: 4 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseDown(mouseEvent());
    // 6 units at 4x zoom is 24px away: a new point, not a finish.
    getPointer.mockReturnValue({ x: 104, y: 105 });
    tool.onMouseDown(mouseEvent());
    expect(tool.newLine).not.toBeNull();
  });

  it("finishDrawing (Enter / double-click) saves a path with 2+ points and drops the preview point", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 200, y: 50 });
    tool.onMouseMove(mouseEvent());
    const line = tool.newLine;

    tool.finishDrawing();

    expect(line?.shape.points()).toEqual([10, 20, 100, 100]);
    expect(tool.newLine).toBeNull();
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("double-click finishes a path in progress", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseDown(mouseEvent());
    tool.onDblClick();
    expect(tool.newLine).toBeNull();
    expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
  });

  it("Esc (cancelDrawing) discards the path without saving", () => {
    const { ornate, getPointer } = mockOrnate({ x: 10, y: 20 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    const line = tool.newLine;

    tool.cancelDrawing();

    expect(tool.newLine).toBeNull();
    expect(line?.shape.getParent()).toBeNull();
    expect(ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("switching tools finishes a real path but discards a one-point stub", () => {
    const real = mockOrnate({ x: 10, y: 20 });
    const t1 = new PathTool(real.ornate);
    t1.onMouseDown(mouseEvent());
    real.getPointer.mockReturnValue({ x: 100, y: 100 });
    t1.onMouseMove(mouseEvent());
    t1.onMouseDown(mouseEvent());
    t1.onDestroy();
    expect(real.ornate.emitSaveEvent).toHaveBeenCalledTimes(1);

    const stub = mockOrnate({ x: 10, y: 20 });
    const t2 = new PathTool(stub.ornate);
    t2.onMouseDown(mouseEvent());
    t2.onDestroy();
    expect(stub.ornate.emitSaveEvent).not.toHaveBeenCalled();
    expect(t2.newLine).toBeNull();
  });

  it("selects the finished path so it can be moved or restyled", () => {
    const { ornate, getPointer } = mockOrnate({ x: 5, y: 10 });
    const tool = new PathTool(ornate);
    tool.onMouseDown(mouseEvent());
    getPointer.mockReturnValue({ x: 100, y: 100 });
    tool.onMouseMove(mouseEvent());
    tool.onMouseDown(mouseEvent());
    const drawn = tool.newLine?.shape;
    tool.finishDrawing();

    const { transformer } = ornate as unknown as {
      transformer: { setSelectedNodes: ReturnType<typeof vi.fn> };
    };
    expect(transformer.setSelectedNodes).toHaveBeenCalledWith([drawn]);
  });
});
