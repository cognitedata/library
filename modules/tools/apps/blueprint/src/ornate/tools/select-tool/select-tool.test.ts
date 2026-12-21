import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { SelectTool } from "./select-tool";

function mouseEvent(target: Konva.Node, shiftKey = false): KonvaEventObject<MouseEvent> {
  return {
    target,
    evt: { shiftKey, metaKey: false, ctrlKey: false } as MouseEvent,
  } as KonvaEventObject<MouseEvent>;
}

describe("SelectTool", () => {
  it("selects a clicked shape and clears selection on stage click", () => {
    const container = document.createElement("div");
    const stage = new Konva.Stage({ container, width: 800, height: 600 });
    const topLayer = new Konva.Layer();
    const mainLayer = new Konva.Layer();
    stage.add(topLayer, mainLayer);

    const rect = new Konva.Rect({
      id: "shape-1",
      x: 10,
      y: 10,
      width: 40,
      height: 40,
      type: "RECT",
      name: "drawing",
    });
    mainLayer.add(rect);

    const setSelectedNodes = vi.fn();
    const ornate = {
      stage,
      layers: { top: topLayer, main: mainLayer },
      transformer: { nodes: vi.fn().mockReturnValue([]), setSelectedNodes },
      tools: { TEXT: { onTextEdit: vi.fn() } },
      getNodeById: vi.fn((id: string) => stage.findOne(`#${id}`)),
    } as unknown as CogniteOrnate;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 20, y: 20 });
    const tool = new SelectTool(ornate);
    tool.onMouseDown(mouseEvent(rect));
    tool.onMouseUp(mouseEvent(rect));
    expect(setSelectedNodes).toHaveBeenCalledWith([rect], false);

    setSelectedNodes.mockClear();
    tool.onMouseDown(mouseEvent(stage));
    tool.onMouseUp(mouseEvent(stage));
    expect(setSelectedNodes).toHaveBeenCalledWith([], false);
  });
});
