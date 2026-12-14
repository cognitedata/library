import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { CogniteOrnate } from "../../ornate";
import { HandTool } from "./hand-tool";

function pointerEvent(): KonvaEventObject<MouseEvent> {
  return {
    evt: { preventDefault: vi.fn() },
  } as unknown as KonvaEventObject<MouseEvent>;
}

function mockOrnate() {
  const container = document.createElement("div");
  const stage = new Konva.Stage({ container, width: 800, height: 600 });
  const setCursor = vi.fn();

  const ornate = {
    stage,
    interactionHandler: { setCursor },
  } as unknown as CogniteOrnate;

  vi.spyOn(stage, "startDrag").mockImplementation(() => stage);
  vi.spyOn(stage, "stopDrag").mockImplementation(() => stage);

  return { ornate, stage, setCursor };
}

describe("HandTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("exposes hand tool metadata", () => {
    const { ornate } = mockOrnate();
    const tool = new HandTool(ornate);
    expect(tool.name).toBe("HAND");
    expect(tool.cursor).toBe("grab");
  });

  it("starts stage drag and switches cursor on mouse down", () => {
    const { ornate, stage, setCursor } = mockOrnate();
    const tool = new HandTool(ornate);
    const event = pointerEvent();

    tool.onMouseDown(event);

    expect(event.evt.preventDefault).toHaveBeenCalled();
    expect(stage.startDrag).toHaveBeenCalled();
    expect(setCursor).toHaveBeenCalledWith("grabbing");
  });

  it("stops drag and restores grab cursor on mouse up", () => {
    const { ornate, stage, setCursor } = mockOrnate();
    const tool = new HandTool(ornate);

    tool.onMouseUp();

    expect(stage.stopDrag).toHaveBeenCalled();
    expect(setCursor).toHaveBeenCalledWith("grab");
  });
});
