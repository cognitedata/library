import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { LineTool } from "./line-tool";

describe("LineTool", () => {
  it("starts a line on mouse down", () => {
    const container = document.createElement("div");
    const stage = new Konva.Stage({ container, width: 800, height: 600 });
    const layer = new Konva.Layer();
    stage.add(layer);

    const ornate = {
      stage,
      style: { stroke: "#123456", strokeWidth: 3 },
      addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
        for (const s of shapes) layer.add(s.shape as Konva.Shape);
      }),
      emitSaveEvent: vi.fn(),
      transformer: { nodes: vi.fn(() => []), setSelectedNodes: vi.fn() },
    } as unknown as CogniteOrnate;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 10, y: 20 });
    vi.spyOn(stage, "findOne").mockReturnValue(undefined);

    const tool = new LineTool(ornate);
    tool.onMouseDown({
      target: { attrs: {} },
      evt: { shiftKey: false },
    } as unknown as KonvaEventObject<MouseEvent>);
    expect(tool.isDrawing).toBe(true);
    expect(tool.newLine?.shape.points()).toEqual([10, 20, 10, 20]);
  });
});
