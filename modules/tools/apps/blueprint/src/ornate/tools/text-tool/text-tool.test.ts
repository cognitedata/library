import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { CogniteOrnate } from "../../ornate";
import { TextTool } from "./text-tool";

describe("TextTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    document.body.innerHTML = "";
  });

  it("opens a text editor overlay on mouse down", () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    const stage = new Konva.Stage({ container, width: 800, height: 600 });
    const topLayer = new Konva.Layer();
    stage.add(topLayer);

    const ornate = {
      stage,
      layers: { top: topLayer },
      style: { fill: "#111111", fontSize: "24" },
      addShape: vi.fn(),
      emitSaveEvent: vi.fn(),
    } as unknown as CogniteOrnate;

    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 40, y: 50 });
    vi.spyOn(stage, "findOne").mockReturnValue(undefined);
    vi.spyOn(container, "getBoundingClientRect").mockReturnValue({
      left: 0,
      top: 0,
      width: 800,
      height: 600,
      right: 800,
      bottom: 600,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    const tool = new TextTool(ornate);
    tool.onMouseDown({
      target: { attrs: { type: "RECT" }, parent: { attrs: {} } },
      evt: { clientX: 100, clientY: 120 },
    } as unknown as KonvaEventObject<MouseEvent>);
    expect(document.querySelector("[contenteditable='true'], textarea")).not.toBeNull();
  });

  it("creating two TextTools appends no <style> element to document.head", () => {
    const beforeCount = document.head.querySelectorAll("style").length;
    const ornate: CogniteOrnate = Object.create(null);

    new TextTool(ornate);
    new TextTool(ornate);

    expect(document.head.querySelectorAll("style").length).toBe(beforeCount);
  });
});
