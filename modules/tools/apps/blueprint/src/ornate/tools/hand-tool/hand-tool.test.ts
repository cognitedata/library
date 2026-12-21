import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { HandTool } from "./hand-tool";

describe("HandTool", () => {
  it("drags the stage and toggles grab/grabbing cursor", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    const setCursor = vi.fn();
    const startDrag = vi.spyOn(stage, "startDrag").mockImplementation(() => stage);
    const stopDrag = vi.spyOn(stage, "stopDrag").mockImplementation(() => stage);

    const tool = new HandTool({
      stage,
      interactionHandler: { setCursor },
    } as unknown as CogniteOrnate);
    expect(tool.name).toBe("HAND");
    tool.onMouseDown({
      evt: { preventDefault: vi.fn() },
    } as unknown as KonvaEventObject<MouseEvent>);
    expect(startDrag).toHaveBeenCalled();
    expect(setCursor).toHaveBeenCalledWith("grabbing");

    tool.onMouseUp();
    expect(stopDrag).toHaveBeenCalled();
    expect(setCursor).toHaveBeenCalledWith("grab");
  });
});
