import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { DEFAULT_TEXT_FRAME } from "../../shapes/text/text-frame";
import { TextTool } from "./text-tool";

function mouseEvent(target: Partial<Konva.Node> & { attrs?: Record<string, unknown> } = {}) {
  const node = {
    attrs: { type: "RECT", ...(target.attrs ?? {}) },
    parent: target.parent ?? { attrs: {} },
  };
  return {
    target: node,
    evt: { clientX: 100, clientY: 120 } as MouseEvent,
  } as KonvaEventObject<MouseEvent>;
}

function mockOrnate() {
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

  vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({
    x: 40,
    y: 50,
  });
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

  return { ornate, container };
}

describe("TextTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    document.body.innerHTML = "";
  });

  it("creates a text shape and opens the editor on mouse down", () => {
    const { ornate } = mockOrnate();
    const tool = new TextTool(ornate);
    const editSpy = vi.spyOn(tool, "onTextEdit").mockImplementation(() => {});

    tool.onMouseDown(mouseEvent());

    expect(ornate.addShape).toHaveBeenCalledTimes(1);
    expect(editSpy).toHaveBeenCalledTimes(1);
    expect(tool.newText?.shape.attrs.type).toBe("TEXT");
  });

  it("sizes new text for the current zoom, so it reads at the style size", () => {
    const { ornate } = mockOrnate();
    ornate.stage.scale({ x: 0.5, y: 0.5 });
    const tool = new TextTool(ornate);
    vi.spyOn(tool, "onTextEdit").mockImplementation(() => {});

    tool.onMouseDown(mouseEvent());

    expect(tool.newText?.shape.fontSize()).toBe(48);
  });

  it("writes the same keys for untouched new text as before frames existed", () => {
    const { ornate } = mockOrnate();
    const tool = new TextTool(ornate);
    vi.spyOn(tool, "onTextEdit").mockImplementation(() => {});
    ornate.style = { ...ornate.style, ...DEFAULT_TEXT_FRAME };
    tool.onMouseDown(mouseEvent());
    const node = tool.newText!.shape;
    const legacy = new Konva.Text({
      id: node.id(),
      text: "",
      x: 40,
      y: 38,
      userGenerated: true,
      type: "TEXT",
      name: "drawing",
      fill: "#111111",
      fontSize: 24,
    });
    expect(node.toObject()).toEqual(legacy.toObject());
  });

  it("centers the first line of new text on the click", () => {
    const { ornate } = mockOrnate();
    const tool = new TextTool(ornate);
    vi.spyOn(tool, "onTextEdit").mockImplementation(() => {});

    tool.onMouseDown(mouseEvent());

    expect(tool.newText?.shape.x()).toBe(40);
    expect(tool.newText?.shape.y()).toBe(50 - 24 / 2);
  });

  it("does not cap new text to a maximum size", () => {
    const { ornate } = mockOrnate();
    ornate.style = { fill: "#111111", fontSize: "1000" };
    const tool = new TextTool(ornate);
    vi.spyOn(tool, "onTextEdit").mockImplementation(() => {});

    tool.onMouseDown(mouseEvent());

    expect(tool.newText?.shape.fontSize()).toBe(1000);
  });

  it("starts a new text box when pressing on existing text", () => {
    const { ornate } = mockOrnate();
    const tool = new TextTool(ornate);
    const editSpy = vi.spyOn(tool, "onTextEdit").mockImplementation(() => {});

    tool.onMouseDown(mouseEvent({ attrs: { type: "TEXT" } }));

    expect(ornate.addShape).toHaveBeenCalledTimes(1);
    expect(editSpy).toHaveBeenCalledTimes(1);
    expect(editSpy).toHaveBeenCalledWith(tool.newText?.shape);
  });

  it("ignores mouse down when parent has boundBoxFunc", () => {
    const { ornate } = mockOrnate();
    const tool = new TextTool(ornate);
    tool.onMouseDown(
      mouseEvent({
        parent: {
          attrs: { boundBoxFunc: () => true },
        } as unknown as Konva.Container,
      })
    );
    expect(ornate.addShape).not.toHaveBeenCalled();
  });

  it("has no double-click handler of its own (the interaction router edits selected text)", () => {
    const { ornate } = mockOrnate();
    expect((new TextTool(ornate) as { onDblClick?: unknown }).onDblClick).toBeUndefined();
  });

  describe("editing an existing text", () => {
    function openEditor() {
      const { ornate } = mockOrnate();
      const text = new Konva.Text({
        id: "t",
        text: "Hello",
        type: "TEXT",
        fontSize: 20,
      });
      ornate.layers.top.add(text);
      const setSelectedNodes = vi.fn();
      (ornate as unknown as { transformer: unknown }).transformer = {
        nodes: vi.fn().mockReturnValue([text]),
        setSelectedNodes,
      };
      const tool = new TextTool(ornate);
      tool.onTextEdit(text);
      const editor = document.body.querySelector<HTMLElement>(".div-textbox") as HTMLElement;
      return { ornate, text, tool, editor, setSelectedNodes };
    }
    // happy-dom's `cancelBubble` is read-only, which the editor assigns to.
    const press = (editor: HTMLElement, key: string) => {
      const event = new KeyboardEvent("keydown", { key, bubbles: true });
      Object.defineProperty(event, "cancelBubble", {
        writable: true,
        value: false,
      });
      editor.dispatchEvent(event);
    };
    const pressEnter = (editor: HTMLElement) => press(editor, "Enter");

    it("opens with the current text and records one 'Edit text' step", () => {
      const { ornate, text, editor } = openEditor();
      expect(editor.textContent).toBe("Hello");
      editor.textContent = "Hello there";
      pressEnter(editor);
      expect(text.text()).toBe("Hello there");
      expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
      expect(ornate.emitSaveEvent).toHaveBeenCalledWith({
        history: HISTORY_LABELS.editText,
      });
    });

    it("an edit that leaves the text empty deletes it in the same step", () => {
      const { ornate, text, tool, editor, setSelectedNodes } = openEditor();
      editor.textContent = "";
      pressEnter(editor);
      expect(text.getStage()).toBeFalsy();
      expect(setSelectedNodes).toHaveBeenCalledWith([]);
      expect(ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
      expect(ornate.emitSaveEvent).toHaveBeenCalledWith({
        history: HISTORY_LABELS.editText,
      });
      expect(tool.isEditing).toBe(false);
    });

    it("keeps the text visible while editing and follows typing live", () => {
      const { text, editor } = openEditor();
      expect(text.opacity()).toBe(1);
      editor.textContent = "Live";
      editor.dispatchEvent(new Event("input", { bubbles: true }));
      expect(text.text()).toBe("Live");
      expect(text.opacity()).toBe(1);
    });

    it("Escape keeps the original text", () => {
      const { text, editor } = openEditor();
      editor.textContent = "changed";
      editor.dispatchEvent(new Event("input", { bubbles: true }));
      expect(text.text()).toBe("changed");
      press(editor, "Escape");
      expect(text.text()).toBe("Hello");
    });
  });

  it("fires destroy hook for in-progress text edits", () => {
    const { ornate } = mockOrnate();
    const tool = new TextTool(ornate);
    const destroy = vi.fn();
    tool.newText = {
      shape: { fire: destroy } as unknown as Konva.Text,
    } as never;
    tool.onDestroy();
    expect(destroy).toHaveBeenCalledWith("ornate_text_destroy");
  });
});
