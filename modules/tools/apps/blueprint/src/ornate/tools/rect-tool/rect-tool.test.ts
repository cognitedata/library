import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { RectTool } from "./rect-tool";

describe("RectTool", () => {
  it("creates a rect on mouse down and adds it to the canvas", () => {
    const container = document.createElement("div");
    const stage = new Konva.Stage({ container, width: 800, height: 600 });
    const layer = new Konva.Layer();
    stage.add(layer);

    const ornate = {
      stage,
      transformer: { nodes: vi.fn(() => []), show: vi.fn(), setSelectedNodes: vi.fn() },
      style: undefined,
      addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
        for (const s of shapes) layer.add(s.shape as Konva.Shape);
      }),
      emitSaveEvent: vi.fn(),
    } as unknown as CogniteOrnate;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 20, y: 30 });
    vi.spyOn(stage, "findOne").mockReturnValue(undefined);

    const tool = new RectTool(ornate);
    tool.onMouseDown({
      target: { attrs: { groupId: "group-1" } },
    } as unknown as KonvaEventObject<MouseEvent>);
    expect(tool.isDrawing).toBe(true);
    expect(ornate.addShape).toHaveBeenCalledTimes(1);
  });
});
