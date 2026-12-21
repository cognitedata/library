import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { CircleTool } from "./circle-tool";

describe("CircleTool", () => {
  it("starts a circle on mouse down and adds it to the canvas", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const ornate = {
      stage,
      transformer: { nodes: vi.fn(() => []), show: vi.fn(), setSelectedNodes: vi.fn() },
      style: { fill: "#abcdef", stroke: "#112233", strokeWidth: 4 },
      addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
        for (const s of shapes) layer.add(s.shape as Konva.Shape);
      }),
      emitSaveEvent: vi.fn(),
    } as unknown as CogniteOrnate;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 50, y: 60 });
    vi.spyOn(stage, "findOne").mockReturnValue(undefined);

    const tool = new CircleTool(ornate);
    tool.onMouseDown({ target: {} } as unknown as KonvaEventObject<MouseEvent>);
    expect(tool.isDrawing).toBe(true);
    expect(ornate.addShape).toHaveBeenCalledTimes(1);
  });
});
