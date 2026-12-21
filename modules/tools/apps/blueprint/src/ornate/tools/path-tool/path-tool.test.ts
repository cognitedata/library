import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { PathTool } from "./path-tool";

describe("PathTool", () => {
  it("starts and extends a path on clicks", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const ornate = {
      stage,
      style: { stroke: "#000", strokeWidth: 4 },
      addShape: vi.fn((shapes: Array<{ shape: Konva.Node }>) => {
        for (const s of shapes) layer.add(s.shape as Konva.Shape);
      }),
      emitSaveEvent: vi.fn(),
      transformer: { nodes: vi.fn(() => []), setSelectedNodes: vi.fn() },
    } as unknown as CogniteOrnate;

    const getPointer = vi
      .spyOn(stage, "getRelativePointerPosition")
      .mockReturnValue({ x: 5, y: 10 });
    vi.spyOn(stage, "findOne").mockReturnValue(undefined);

    const tool = new PathTool(ornate);
    const evt = {
      target: { attrs: {}, id: () => "" },
      evt: { shiftKey: false },
    } as unknown as KonvaEventObject<MouseEvent>;
    tool.onMouseDown(evt);
    getPointer.mockReturnValue({ x: 30, y: 40 });
    tool.onMouseDown(evt);
    expect(tool.newLine?.shape.points()).toEqual([5, 10, 5, 10, 30, 40]);
  });
});
