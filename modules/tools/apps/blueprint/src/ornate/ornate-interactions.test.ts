import { konvaMouseEvent, mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { type Mock, afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { LOCKED_ATTEMPT_EVENT } from "./lock/frozen";
import { CogniteOrnate } from "./ornate";
import { Rect } from "./shapes";

describe("OrnateInteractions", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("ornate-interactions-test");
    ornate = new CogniteOrnate({ container: "#ornate-interactions-test" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("forwards left-click mouse down to active tool", () => {
    const onMouseDown = vi.fn();
    ornate.activeTool = { ...ornate.tools.RECT, onMouseDown };
    ornate.interactionHandler.onStageMouseDown(konvaMouseEvent());
    expect(onMouseDown).toHaveBeenCalled();
  });

  it("starts stage drag on right mouse button", () => {
    const startDrag = vi.spyOn(ornate.stage, "startDrag");
    ornate.interactionHandler.onStageMouseDown(konvaMouseEvent({}, 2));
    expect(startDrag).toHaveBeenCalled();
  });

  it("stops drag on right mouse button up", () => {
    const stopDrag = vi.spyOn(ornate.stage, "stopDrag");
    ornate.interactionHandler.onStageMouseUp(konvaMouseEvent({}, 2));
    expect(stopDrag).toHaveBeenCalled();
  });

  it("sets cursor from active tool on mouse move", () => {
    ornate.setActiveTool("HAND");
    ornate.interactionHandler.onStageMouseMove(konvaMouseEvent({ eventListeners: {} }));
    expect(ornate.host.style.cursor).toBe("grab");
  });

  it("prevents default on context menu", () => {
    const preventDefault = vi.fn();
    ornate.interactionHandler.onStageContextMenu({
      evt: { preventDefault },
    } as never);
    expect(preventDefault).toHaveBeenCalled();
  });

  it("zooms stage on wheel with ctrl key", () => {
    vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue({
      x: 400,
      y: 300,
    });
    const scaleBefore = ornate.stage.scaleX();
    ornate.interactionHandler.onStageMouseWheel({
      evt: { preventDefault: vi.fn(), ctrlKey: true, deltaY: 100 },
    } as never);
    expect(ornate.stage.scaleX()).not.toBe(scaleBefore);
  });

  it("destroys without throwing", () => {
    expect(() => ornate.interactionHandler.destroy()).not.toThrow();
  });

  it("pans stage on wheel without ctrl (touchpad scroll)", () => {
    const yBefore = ornate.stage.y();
    ornate.interactionHandler.onStageMouseWheel({
      evt: { preventDefault: vi.fn(), ctrlKey: false, deltaX: 0, deltaY: 50 },
    } as never);
    expect(ornate.stage.y()).not.toBe(yBefore);
  });

  it("forwards mouse up to active tool on left button", () => {
    const onMouseUp = vi.fn();
    ornate.activeTool = { ...ornate.tools.RECT, onMouseUp };
    ornate.interactionHandler.onStageMouseUp(konvaMouseEvent());
    expect(onMouseUp).toHaveBeenCalled();
  });

  it("sets pointer cursor when target has click listeners", () => {
    ornate.setActiveTool("HAND");
    ornate.interactionHandler.onStageMouseMove(
      konvaMouseEvent({ eventListeners: { click: vi.fn() } })
    );
    expect(ornate.host.style.cursor).toBe("pointer");
  });

  it("stops stage drag on mouse enter when dragging", () => {
    vi.spyOn(ornate.stage, "isDragging").mockReturnValue(true);
    const stopDrag = vi.spyOn(ornate.stage, "stopDrag");
    ornate.interactionHandler.onStageMouseEnter();
    expect(stopDrag).toHaveBeenCalled();
  });

  it("forwards double-click to active tool", () => {
    const onDblClick = vi.fn();
    ornate.activeTool = { ...ornate.tools.RECT, onDblClick };
    ornate.interactionHandler.onStageDblClick(konvaMouseEvent());
    expect(onDblClick).toHaveBeenCalled();
  });

  it("onZoom without pointer uses stage center", () => {
    const scaleBefore = ornate.stage.scaleX();
    ornate.interactionHandler.onZoom(0.05, false);
    expect(ornate.stage.scaleX()).not.toBe(scaleBefore);
  });

  it("onZoom returns early when pointer position is unavailable", () => {
    vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue(null);
    const scaleBefore = ornate.stage.scaleX();
    ornate.interactionHandler.onZoom(0.05, true);
    expect(ornate.stage.scaleX()).toBe(scaleBefore);
  });

  describe("keyboard focus and stale gestures", () => {
    it("focuses the canvas when it is pressed", () => {
      const input = document.createElement("input");
      document.body.append(input);
      input.focus();
      ornate.interactionHandler.onStageMouseDown(konvaMouseEvent());
      expect(document.activeElement).toBe(ornate.stage.container());
      expect(ornate.stage.container().tabIndex).toBe(0);
    });

    it("cancels a press-drag drawing whose release was lost (buttonless move)", () => {
      const cancelDrawing = vi.fn();
      ornate.activeTool = {
        name: "RECT",
        isDrawing: true,
        cancelDrawing,
      } as never;
      ornate.interactionHandler.onStageMouseMove({
        target: ornate.stage,
        evt: { buttons: 1 },
      } as never);
      expect(cancelDrawing).not.toHaveBeenCalled();
      ornate.interactionHandler.onStageMouseMove({
        target: ornate.stage,
        evt: { buttons: 0 },
      } as never);
      expect(cancelDrawing).toHaveBeenCalledTimes(1);
    });

    it("never cancels a click-by-click path on a buttonless move", () => {
      const cancelDrawing = vi.fn();
      ornate.activeTool = {
        name: "PATH",
        isDrawing: true,
        cancelDrawing,
      } as never;
      ornate.interactionHandler.onStageMouseMove({
        target: ornate.stage,
        evt: { buttons: 0 },
      } as never);
      expect(cancelDrawing).not.toHaveBeenCalled();
    });

    it("never cancels a line in await phase on a buttonless move", () => {
      const cancelDrawing = vi.fn();
      ornate.activeTool = {
        name: "LINE",
        isDrawing: true,
        isDragging: false,
        cancelDrawing,
      } as never;
      ornate.interactionHandler.onStageMouseMove({
        target: ornate.stage,
        evt: { buttons: 0 },
      } as never);
      expect(cancelDrawing).not.toHaveBeenCalled();
    });

    it("cancels a line during an actual drag whose release was lost (buttonless move)", () => {
      const cancelDrawing = vi.fn();
      ornate.activeTool = {
        name: "LINE",
        isDrawing: true,
        isDragging: true,
        cancelDrawing,
      } as never;
      ornate.interactionHandler.onStageMouseMove({
        target: ornate.stage,
        evt: { buttons: 1 },
      } as never);
      expect(cancelDrawing).not.toHaveBeenCalled();
      ornate.interactionHandler.onStageMouseMove({
        target: ornate.stage,
        evt: { buttons: 0 },
      } as never);
      expect(cancelDrawing).toHaveBeenCalledTimes(1);
    });

    it("window blur stops a running transform and a stuck Space-to-pan", () => {
      const stopTransform = vi.spyOn(ornate.transformer, "stopTransform");
      vi.spyOn(ornate.transformer, "isTransforming").mockReturnValue(true);
      ornate.previousTool = ornate.tools.SELECT;
      ornate.activeTool = ornate.tools.HAND;
      window.dispatchEvent(new Event("blur"));
      expect(stopTransform).toHaveBeenCalled();
      expect(ornate.activeTool?.name).toBe("SELECT");
      expect(ornate.previousTool).toBeUndefined();
    });
  });

  describe("drawing tools over the current selection", () => {
    const press = (target: unknown, evt: Record<string, unknown> = {}) =>
      ({ target, evt: { button: 0, ...evt } }) as never;

    let selected: Konva.Node;
    let other: Konva.Node;
    const onMouseDown = vi.fn();
    const onMouseUp = vi.fn();

    beforeEach(() => {
      onMouseDown.mockClear();
      onMouseUp.mockClear();
      ornate.addShape([
        new Rect({ id: "sel", x: 0, y: 0, width: 50, height: 50 }),
        new Rect({ id: "other", x: 200, y: 0, width: 50, height: 50 }),
      ]);
      selected = ornate.getNodeById("sel") as Konva.Node;
      other = ornate.getNodeById("other") as Konva.Node;
      ornate.transformer.setSelectedNodes([selected] as never);
      ornate.activeTool = {
        ...ornate.tools.RECT,
        onMouseDown,
        onMouseUp,
      } as never;
    });

    it("lets a press on the selection move it instead of drawing", () => {
      ornate.interactionHandler.onStageMouseDown(press(selected));
      ornate.interactionHandler.onStageMouseUp(press(selected));
      expect(onMouseDown).not.toHaveBeenCalled();
      expect(onMouseUp).not.toHaveBeenCalled();
    });

    it("lets a press anywhere in the selection's box move it instead of drawing", () => {
      const back = ornate.transformer.findOne(".back") as Konva.Node;
      ornate.interactionHandler.onStageMouseDown(press(back));
      ornate.interactionHandler.onStageMouseUp(press(back));
      expect(onMouseDown).not.toHaveBeenCalled();
      expect(onMouseUp).not.toHaveBeenCalled();
    });

    it("keeps a modifier-click on the selection as a plain move, without the select tool", () => {
      const selectDown = vi.spyOn(ornate.tools.SELECT, "onMouseDown").mockImplementation(() => {});
      const back = ornate.transformer.findOne(".back") as Konva.Node;
      ornate.interactionHandler.onStageMouseDown(press(back, { shiftKey: true }));
      ornate.interactionHandler.onStageMouseDown(press(selected, { shiftKey: true }));
      expect(selectDown).not.toHaveBeenCalled();
      expect(onMouseDown).not.toHaveBeenCalled();
      expect(ornate.transformer.nodes()).toEqual([selected]);
    });

    it("lets a press on the resize handles resize instead of drawing", () => {
      const anchor = ornate.transformer.findOne(".top-left") as Konva.Node;
      ornate.interactionHandler.onStageMouseDown(press(anchor));
      expect(onMouseDown).not.toHaveBeenCalled();
    });

    it("still draws on empty canvas and on shapes that are not selected", () => {
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      ornate.interactionHandler.onStageMouseDown(press(other));
      expect(onMouseDown).toHaveBeenCalledTimes(2);
    });

    it("clears the selection before the tool starts, not when the new shape is done", () => {
      const selectionAtStart: number[] = [];
      onMouseDown.mockImplementation(() =>
        selectionAtStart.push(ornate.transformer.nodes().length)
      );
      ornate.interactionHandler.onStageMouseDown(press(other));
      expect(selectionAtStart).toEqual([0]);
      expect(ornate.transformer.nodes()).toEqual([]);
      onMouseDown.mockReset();
    });

    it("clears the last rect as the next one starts and selects the new one when done", () => {
      ornate.activeTool = ornate.tools.RECT;
      const pointer = { x: 300, y: 300 };
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockImplementation(() => ({
        ...pointer,
      }));
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      pointer.x = 400;
      pointer.y = 400;
      ornate.interactionHandler.onStageMouseMove(press(ornate.stage));
      ornate.interactionHandler.onStageMouseUp(press(ornate.stage));
      const first = ornate.transformer.nodes()[0];
      expect(first?.attrs.type).toBe("RECT");

      pointer.x = 500;
      pointer.y = 500;
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      expect(ornate.transformer.nodes()).toEqual([]);
      pointer.x = 600;
      pointer.y = 600;
      ornate.interactionHandler.onStageMouseMove(press(ornate.stage));
      expect(ornate.transformer.nodes()).toEqual([]);
      ornate.interactionHandler.onStageMouseUp(press(ornate.stage));
      const second = ornate.transformer.nodes();
      expect(second).toHaveLength(1);
      expect(second[0]).not.toBe(first);
    });

    it("clears the last text as a new text box starts", () => {
      ornate.activeTool = ornate.tools.TEXT;
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockReturnValue({
        x: 300,
        y: 300,
      });
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      const editor = document.body.querySelector<HTMLElement>(".div-textbox") as HTMLElement;
      editor.textContent = "A";
      const enter = new KeyboardEvent("keydown", {
        key: "Enter",
        bubbles: true,
      });
      Object.defineProperty(enter, "cancelBubble", {
        writable: true,
        value: false,
      });
      editor.dispatchEvent(enter);
      const text = ornate.transformer.nodes()[0];
      expect(text?.attrs.type).toBe("TEXT");

      // A press elsewhere drops the selected text as the new box opens.
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      expect(ornate.transformer.nodes()).toEqual([]);
      expect(document.body.querySelector(".div-textbox")).not.toBeNull();
    });

    it("edits the selected text on double-click, whichever drawing tool is active", () => {
      const text = new Konva.Text({
        id: "txt",
        text: "Hi",
        type: "TEXT",
      } as never);
      ornate.layers.main.add(text);
      ornate.transformer.setSelectedNodes([text] as never);
      const edit = vi
        .spyOn(
          ornate.tools.TEXT as unknown as {
            onTextEdit: (n: Konva.Text) => void;
          },
          "onTextEdit"
        )
        .mockImplementation(() => {});
      ornate.interactionHandler.onStageDblClick(press(text));
      expect(edit).toHaveBeenCalledWith(text);
    });

    it("does not edit unselected text on double-click", () => {
      const text = new Konva.Text({
        id: "txt2",
        text: "Hi",
        type: "TEXT",
      } as never);
      ornate.layers.main.add(text);
      const edit = vi
        .spyOn(
          ornate.tools.TEXT as unknown as {
            onTextEdit: (n: Konva.Text) => void;
          },
          "onTextEdit"
        )
        .mockImplementation(() => {});
      ornate.activeTool = ornate.tools.TEXT;
      ornate.interactionHandler.onStageDblClick(press(text));
      expect(edit).not.toHaveBeenCalled();
    });

    it("keeps clicks for a drawing in progress", () => {
      ornate.activeTool = {
        ...ornate.tools.PATH,
        isDrawing: true,
        onMouseDown,
      } as never;
      ornate.interactionHandler.onStageMouseDown(press(selected));
      expect(onMouseDown).toHaveBeenCalledTimes(1);
    });

    it("sends second click to the line tool even over selection", () => {
      ornate.activeTool = {
        ...ornate.tools.LINE,
        isDrawing: true,
        isDragging: false,
        onMouseDown,
      } as never;
      ornate.interactionHandler.onStageMouseDown(press(selected));
      expect(onMouseDown).toHaveBeenCalledTimes(1);
    });

    it("shows a move cursor over the selection and the tool cursor elsewhere", () => {
      ornate.interactionHandler.onStageMouseMove(press(selected));
      expect(ornate.stage.container().style.cursor).toBe("move");
      ornate.interactionHandler.onStageMouseMove(
        Object.assign(press(other), {
          target: Object.assign(other, { eventListeners: {} }),
        })
      );
      expect(ornate.stage.container().style.cursor).toBe("crosshair");
    });

    it("is inactive for the select tool itself (it handles selection)", () => {
      const selectDown = vi.spyOn(ornate.tools.SELECT, "onMouseDown").mockImplementation(() => {});
      ornate.setActiveTool("SELECT");
      ornate.interactionHandler.onStageMouseDown(press(selected));
      expect(selectDown).toHaveBeenCalledTimes(1);
    });
  });

  describe("shape tools on a locked document", () => {
    const SHAPE_TOOLS = ["RECT", "CIRCLE", "LINE", "PATH", "TEXT"] as const;
    const press = (target: unknown) =>
      ({ target, evt: { button: 0, buttons: 1, preventDefault: vi.fn() } }) as never;
    const pointer = { x: 50, y: 50 };
    let attempts: Mock<() => void>;

    /** A document (sheet pixels inside its group) and one annotation box on it. */
    const mountDocument = (locked: boolean) => {
      const doc = new Konva.Group({ id: "doc", type: "FILE_URL", name: "FILE_URL", locked });
      const sheet = new Konva.Rect({
        width: 500,
        height: 400,
        groupId: "doc",
        forceSelectGroup: true,
        preventSerialize: true,
      });
      doc.add(sheet);
      const box = new Konva.Rect({ id: "box", type: "RECT", name: "drawing", parentFileId: "doc" });
      ornate.layers.main.add(doc, box);
      return { doc, sheet, box };
    };

    const nodeCount = () => ornate.layers.main.find(() => true).length;

    /** Press on `target`, drag 100 px and release, the way a user draws. */
    const drawOn = (target: Konva.Node) => {
      pointer.x = 50;
      pointer.y = 50;
      ornate.interactionHandler.onStageMouseDown(press(target));
      pointer.x = 150;
      pointer.y = 150;
      ornate.interactionHandler.onStageMouseMove(press(target));
      ornate.interactionHandler.onStageMouseUp(press(target));
    };

    beforeEach(() => {
      pointer.x = 50;
      pointer.y = 50;
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockImplementation(() => ({
        ...pointer,
      }));
      vi.spyOn(ornate.stage, "getPointerPosition").mockImplementation(() => ({ ...pointer }));
      attempts = vi.fn<() => void>();
      ornate.stage.on(LOCKED_ATTEMPT_EVENT, attempts);
    });

    it.each(SHAPE_TOOLS)("%s starts nothing on a locked document and says why", (tool) => {
      const { sheet, box } = mountDocument(true);
      ornate.setActiveTool(tool);
      const saves = vi.fn();
      ornate.stage.on(ornate.SAVE_EVENT, saves);
      const before = nodeCount();

      drawOn(sheet);
      drawOn(box);

      expect(nodeCount()).toBe(before);
      expect(ornate.groups.doc).toBeUndefined();
      expect(document.body.querySelector(".div-textbox")).toBeNull();
      expect(saves).not.toHaveBeenCalled();
      expect(attempts).toHaveBeenCalledTimes(2);
      expect(ornate.interactionHandler.isGestureActive()).toBe(false);
    });

    it.each(SHAPE_TOOLS)("%s still adds its shape on an unlocked document", (tool) => {
      const { sheet } = mountDocument(false);
      ornate.setActiveTool(tool);
      const before = nodeCount();

      drawOn(sheet);

      expect(nodeCount()).toBeGreaterThan(before);
      expect(attempts).not.toHaveBeenCalled();
    });

    it("puts a rectangle drawn on an unlocked document in its drawings group, as before", () => {
      const { sheet } = mountDocument(false);
      ornate.setActiveTool("RECT");
      drawOn(sheet);
      const drawn = ornate.transformer.nodes()[0];
      expect(drawn?.attrs.type).toBe("RECT");
      expect(drawn?.getParent()?.id()).toBe("drawings-doc");
    });

    it("shows a not-allowed cursor while the blocked press is held", () => {
      const { sheet } = mountDocument(true);
      ornate.setActiveTool("RECT");
      ornate.interactionHandler.onStageMouseDown(press(sheet));
      ornate.interactionHandler.onStageMouseMove(press(sheet));
      expect(ornate.stage.container().style.cursor).toBe("not-allowed");
      ornate.interactionHandler.onStageMouseUp(press(sheet));
    });

    it("still draws on a free shape that lies on top of a locked document", () => {
      mountDocument(true);
      ornate.addShape([new Rect({ id: "free", x: 0, y: 0, width: 300, height: 300 })]);
      ornate.setActiveTool("RECT");
      const before = nodeCount();
      drawOn(ornate.getNodeById("free") as Konva.Node);
      expect(nodeCount()).toBe(before + 1);
      expect(attempts).not.toHaveBeenCalled();
    });

    it("lets a path that was started elsewhere keep its clicks over a locked document", () => {
      const { sheet } = mountDocument(true);
      ornate.setActiveTool("PATH");
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      ornate.interactionHandler.onStageMouseUp(press(ornate.stage));
      pointer.x = 300;
      pointer.y = 300;
      ornate.interactionHandler.onStageMouseDown(press(sheet));
      const path = ornate.tools.PATH as { newLine: { shape: Konva.Line } | null };
      expect(path.newLine?.shape.points()).toHaveLength(6);
      expect(attempts).not.toHaveBeenCalled();
    });

    it("blocks a press on a locked selection instead of stepping aside to move it", () => {
      const { doc } = mountDocument(true);
      ornate.transformer.setSelectedNodes([doc] as never);
      ornate.setActiveTool("RECT");
      const onMouseDown = vi.spyOn(ornate.tools.RECT, "onMouseDown");
      const back = ornate.transformer.findOne(".back") as Konva.Node;
      ornate.interactionHandler.onStageMouseDown(press(back));
      ornate.interactionHandler.onStageMouseUp(press(back));
      expect(onMouseDown).not.toHaveBeenCalled();
      expect(attempts).toHaveBeenCalledTimes(1);
    });

    it("still steps aside for a selection with something movable in it", () => {
      const { doc } = mountDocument(true);
      ornate.addShape([new Rect({ id: "free", x: 600, y: 0, width: 50, height: 50 })]);
      ornate.transformer.setSelectedNodes([doc, ornate.getNodeById("free")] as never);
      ornate.setActiveTool("RECT");
      const onMouseDown = vi.spyOn(ornate.tools.RECT, "onMouseDown");
      const back = ornate.transformer.findOne(".back") as Konva.Node;
      ornate.interactionHandler.onStageMouseDown(press(back));
      expect(onMouseDown).not.toHaveBeenCalled();
      expect(attempts).not.toHaveBeenCalled();
      ornate.interactionHandler.onStageMouseUp(press(back));
    });

    it("does not report a stamp on a locked sheet: a stamp is never attached to it", () => {
      const { sheet } = mountDocument(true);
      ornate.setActiveTool("STAMP");
      drawOn(sheet);
      expect(attempts).not.toHaveBeenCalled();
    });

    it("does not report the press that ends a text edit on a locked sheet", () => {
      const { sheet } = mountDocument(true);
      ornate.setActiveTool("TEXT");
      (ornate.tools.TEXT as { isEditing: boolean }).isEditing = true;
      ornate.interactionHandler.onStageMouseDown(press(sheet));
      ornate.interactionHandler.onStageMouseUp(press(sheet));
      expect(attempts).not.toHaveBeenCalled();
    });

    it("never blocks the select or hand tools, or a view-only canvas", () => {
      const { sheet } = mountDocument(true);
      for (const tool of ["SELECT", "HAND"] as const) {
        ornate.setActiveTool(tool);
        drawOn(sheet);
      }
      ornate.setActiveTool("RECT");
      ornate.readOnly = true;
      drawOn(sheet);
      expect(attempts).not.toHaveBeenCalled();
    });
  });

  describe("a tool handler that throws", () => {
    const press = (target: unknown) => ({ target, evt: { button: 0, buttons: 1 } }) as never;

    it("ends the gesture so nothing stays in progress", () => {
      ornate.setActiveTool("RECT");
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockReturnValue({ x: 10, y: 10 });
      vi.spyOn(ornate, "addShape").mockImplementation(() => {
        throw new Error("boom");
      });
      expect(() => ornate.interactionHandler.onStageMouseDown(press(ornate.stage))).toThrow("boom");
      expect((ornate.tools.RECT as { isDrawing: boolean }).isDrawing).toBe(false);
      expect(ornate.interactionHandler.isGestureActive()).toBe(false);
    });

    it("ends a move and a release that fail too", () => {
      const fail = () => {
        throw new Error("boom");
      };
      ornate.activeTool = {
        ...ornate.tools.LINE,
        onMouseMove: fail,
        onMouseUp: fail,
      } as never;
      ornate.interactionHandler.onStageMouseDown(press(ornate.stage));
      expect(() => ornate.interactionHandler.onStageMouseMove(press(ornate.stage))).toThrow();
      expect(() => ornate.interactionHandler.onStageMouseUp(press(ornate.stage))).toThrow();
      expect(ornate.interactionHandler.isGestureActive()).toBe(false);
    });

    it("still releases a held Space-to-pan when cancelling a drawing fails", () => {
      const releaseTemporaryPan = vi.spyOn(ornate, "releaseTemporaryPan");
      ornate.activeTool = {
        name: "RECT",
        isDrawing: true,
        cancelDrawing: () => {
          throw new Error("boom");
        },
      } as never;
      expect(() => ornate.interactionHandler.abortStaleGestures()).toThrow("boom");
      expect(releaseTemporaryPan).toHaveBeenCalled();
    });
  });

  describe("press guards", () => {
    it("keep a claimed left press from every tool, and the matching release too", () => {
      const onMouseDown = vi.fn();
      const onMouseUp = vi.fn();
      ornate.activeTool = { ...ornate.tools.RECT, onMouseDown, onMouseUp };
      const remove = ornate.interactionHandler.addPressGuard(() => true);

      ornate.interactionHandler.onStageMouseDown(konvaMouseEvent());
      ornate.interactionHandler.onStageMouseUp(konvaMouseEvent());
      expect(onMouseDown).not.toHaveBeenCalled();
      expect(onMouseUp).not.toHaveBeenCalled();

      remove();
      ornate.interactionHandler.onStageMouseDown(konvaMouseEvent());
      ornate.interactionHandler.onStageMouseUp(konvaMouseEvent());
      expect(onMouseDown).toHaveBeenCalledTimes(1);
      expect(onMouseUp).toHaveBeenCalledTimes(1);
    });

    it("don't see a right press, which pans and opens the menu", () => {
      const guard = vi.fn(() => true);
      ornate.interactionHandler.addPressGuard(guard);
      const startDrag = vi.spyOn(ornate.stage, "startDrag");

      ornate.interactionHandler.onStageMouseDown(konvaMouseEvent({}, 2));

      expect(guard).not.toHaveBeenCalled();
      expect(startDrag).toHaveBeenCalled();
    });

    it("let the tools have a press no guard claims", () => {
      const onMouseDown = vi.fn();
      ornate.activeTool = { ...ornate.tools.RECT, onMouseDown };
      ornate.interactionHandler.addPressGuard(() => false);

      ornate.interactionHandler.onStageMouseDown(konvaMouseEvent());

      expect(onMouseDown).toHaveBeenCalledTimes(1);
    });
  });
});
