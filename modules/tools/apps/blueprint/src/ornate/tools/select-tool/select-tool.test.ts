import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { LOCKED_ATTEMPT_EVENT } from "../../lock/frozen";
import type { CogniteOrnate } from "../../ornate";
import { SelectTool } from "./select-tool";

function mouseEvent(
  target: Konva.Node,
  modifiers: boolean | Partial<Pick<MouseEvent, "shiftKey" | "metaKey" | "ctrlKey">> = false
): KonvaEventObject<MouseEvent> {
  const mods = typeof modifiers === "boolean" ? { shiftKey: modifiers } : modifiers;
  return {
    target,
    evt: { shiftKey: false, metaKey: false, ctrlKey: false, ...mods } as MouseEvent,
  } as KonvaEventObject<MouseEvent>;
}

function mockOrnate() {
  const container = document.createElement("div");
  const stage = new Konva.Stage({ container, width: 800, height: 600 });
  const topLayer = new Konva.Layer();
  const mainLayer = new Konva.Layer();
  stage.add(topLayer);
  stage.add(mainLayer);

  const setSelectedNodes = vi.fn();
  const transformer = {
    nodes: vi.fn().mockReturnValue([]),
    setSelectedNodes,
  };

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

  const ornate = {
    stage,
    layers: { top: topLayer, main: mainLayer },
    transformer,
    tools: { TEXT: { onTextEdit: vi.fn() } },
    getNodeById: vi.fn((id: string) => stage.findOne(`#${id}`)),
  } as unknown as CogniteOrnate;

  vi.spyOn(stage, "getRelativePointerPosition")
    .mockReturnValueOnce({ x: 20, y: 20 })
    .mockReturnValue({ x: 120, y: 120 });

  return { ornate, rect, setSelectedNodes, topLayer, mainLayer };
}

describe("SelectTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("clears selection on destroy", () => {
    const { ornate, setSelectedNodes } = mockOrnate();
    const tool = new SelectTool(ornate);
    tool.onDestroy();
    expect(setSelectedNodes).toHaveBeenCalledWith([]);
  });

  it("starts marquee highlight for unselectable targets", () => {
    const { ornate, topLayer, mainLayer } = mockOrnate();
    const bg = new Konva.Rect({
      id: "bg",
      x: 0,
      y: 0,
      width: 800,
      height: 600,
      unselectable: true,
      name: "stage-bg",
    });
    mainLayer.add(bg);

    const tool = new SelectTool(ornate);
    tool.onMouseDown(mouseEvent(bg));

    expect(topLayer.find(".ornate-highlight-area").length).toBe(1);
  });

  it("selects intersecting shapes after area drag", () => {
    const { ornate, rect, setSelectedNodes, mainLayer } = mockOrnate();
    const tool = new SelectTool(ornate);
    const bg = new Konva.Rect({
      id: "bg",
      x: 0,
      y: 0,
      width: 800,
      height: 600,
      unselectable: true,
      name: "stage-bg",
    });
    mainLayer.add(bg);

    tool.onMouseDown(mouseEvent(bg));
    tool.onMouseMove();
    tool.onMouseUp(mouseEvent(bg));

    expect(setSelectedNodes).toHaveBeenCalled();
    const selected = setSelectedNodes.mock.calls.at(-1)?.[0] as Konva.Node[];
    expect(selected.some((node) => node.id() === rect.id())).toBe(true);
  });

  it("delegates text double-click to the text tool editor", () => {
    const { ornate } = mockOrnate();
    const text = new Konva.Text({
      id: "text-1",
      text: "Hello",
      type: "TEXT",
      x: 5,
      y: 5,
    });
    const tool = new SelectTool(ornate);
    tool.onDblClick(mouseEvent(text));
    expect(ornate.tools.TEXT.onTextEdit).toHaveBeenCalledWith(text);
  });

  it("skips text double-click editing when ornate is readOnly", () => {
    const { ornate } = mockOrnate();
    ornate.readOnly = true;
    const text = new Konva.Text({
      id: "text-ro",
      text: "Hello",
      type: "TEXT",
      x: 5,
      y: 5,
    });
    const tool = new SelectTool(ornate);
    tool.onDblClick(mouseEvent(text));
    expect(ornate.tools.TEXT.onTextEdit).not.toHaveBeenCalled();
  });

  it("ignores double-click on transformer anchors", () => {
    const { ornate } = mockOrnate();
    const anchor = new Konva.Circle({ name: "top-left_anchor", radius: 4 });
    const tool = new SelectTool(ornate);
    tool.onDblClick(mouseEvent(anchor));
    expect(ornate.tools.TEXT.onTextEdit).not.toHaveBeenCalled();
  });

  it("selects a clickable shape without marquee drag", () => {
    const { ornate, rect, setSelectedNodes } = mockOrnate();
    const tool = new SelectTool(ornate);
    vi.spyOn(ornate.stage, "getRelativePointerPosition")
      .mockReset()
      .mockReturnValue({ x: 15, y: 15 });

    tool.onMouseDown(mouseEvent(rect));
    tool.onMouseUp(mouseEvent(rect, true));

    expect(setSelectedNodes).toHaveBeenCalledWith([rect], true);
  });

  describe("modifier-click multi-select", () => {
    const click = (
      tool: SelectTool,
      target: Konva.Node,
      mods: Parameters<typeof mouseEvent>[1]
    ) => {
      tool.onMouseDown(mouseEvent(target, mods));
      tool.onMouseUp(mouseEvent(target, mods));
    };
    const setPlatform = (platform: string) =>
      vi.spyOn(window.navigator, "platform", "get").mockReturnValue(platform);

    it("Cmd-click adds to the selection on Mac", () => {
      setPlatform("MacIntel");
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, { metaKey: true });
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], true);
    });

    it("Ctrl-click adds to the selection on Windows/Linux", () => {
      setPlatform("Win32");
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, { ctrlKey: true });
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], true);
    });

    it("Ctrl-click on a Mac is a right click, not a multi-select", () => {
      setPlatform("MacIntel");
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, { ctrlKey: true });
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], false);
    });

    it("a plain click replaces the selection", () => {
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, false);
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], false);
    });

    it("modifier-click on an already selected shape removes it", () => {
      setPlatform("MacIntel");
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      (ornate.transformer.nodes as ReturnType<typeof vi.fn>).mockReturnValue([rect]);
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, { metaKey: true });
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], true);
    });

    it("a plain click on an already selected shape keeps the selection", () => {
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      (ornate.transformer.nodes as ReturnType<typeof vi.fn>).mockReturnValue([rect]);
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, false);
      expect(setSelectedNodes).not.toHaveBeenCalled();
    });

    it("a plain click on one shape of a multi-selection selects only that shape", () => {
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      const other = new Konva.Rect({ id: "other", type: "RECT" });
      (ornate.transformer.nodes as ReturnType<typeof vi.fn>).mockReturnValue([rect, other]);
      vi.spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      click(new SelectTool(ornate), rect, false);
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], false);
    });

    it("dragging one shape of a multi-selection keeps the whole selection", () => {
      const { ornate, rect, setSelectedNodes } = mockOrnate();
      const other = new Konva.Rect({ id: "other", type: "RECT" });
      (ornate.transformer.nodes as ReturnType<typeof vi.fn>).mockReturnValue([rect, other]);
      const pointer = vi
        .spyOn(ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 15, y: 15 });
      const tool = new SelectTool(ornate);
      tool.onMouseDown(mouseEvent(rect, false));
      pointer.mockReturnValue({ x: 80, y: 80 });
      tool.onMouseUp(mouseEvent(rect, false));
      expect(setSelectedNodes).not.toHaveBeenCalled();
    });

    it("a modifier marquee adds to the selection", () => {
      setPlatform("MacIntel");
      const { ornate, setSelectedNodes, mainLayer } = mockOrnate();
      const bg = new Konva.Rect({ id: "bg", width: 800, height: 600, unselectable: true });
      mainLayer.add(bg);
      const tool = new SelectTool(ornate);
      tool.onMouseDown(mouseEvent(bg, { metaKey: true }));
      tool.onMouseMove();
      tool.onMouseUp(mouseEvent(bg, { metaKey: true }));
      expect(setSelectedNodes.mock.calls.at(-1)?.[1]).toBe(true);
    });
  });

  describe("editing text", () => {
    function setup(textAttrs: Record<string, unknown> = {}) {
      const mocks = mockOrnate();
      const text = new Konva.Text({
        id: "text-1",
        text: "Hello",
        type: "TEXT",
        name: "drawing",
        x: 100,
        y: 100,
        fontSize: 20,
        ...textAttrs,
      });
      mocks.mainLayer.add(text);
      vi.spyOn(mocks.ornate.stage, "getRelativePointerPosition")
        .mockReset()
        .mockReturnValue({ x: 110, y: 110 });
      const edit = mocks.ornate.tools.TEXT.onTextEdit as unknown as ReturnType<typeof vi.fn>;
      const select = (...nodes: Konva.Node[]) =>
        (mocks.ornate.transformer.nodes as ReturnType<typeof vi.fn>).mockReturnValue(nodes);
      const click = (target: Konva.Node, additive = false) => {
        const tool = new SelectTool(mocks.ornate);
        tool.onMouseDown(mouseEvent(target, additive));
        tool.onMouseUp(mouseEvent(target, additive));
      };
      return { ...mocks, text, edit, select, click };
    }

    it("a click selects an unselected text without editing it", () => {
      const { text, edit, click, setSelectedNodes } = setup();
      click(text);
      expect(setSelectedNodes).toHaveBeenCalledWith([text], false);
      expect(edit).not.toHaveBeenCalled();
    });

    it("a click on the only selected text starts editing", () => {
      const { text, edit, select, click, setSelectedNodes } = setup();
      select(text);
      click(text);
      expect(edit).toHaveBeenCalledWith(text);
      expect(setSelectedNodes).not.toHaveBeenCalled();
    });

    it("a click on one text of a multi-selection selects only it, without editing", () => {
      const { text, edit, select, click, setSelectedNodes } = setup();
      const other = new Konva.Rect({ id: "other", type: "RECT" });
      select(text, other);
      click(text);
      expect(setSelectedNodes).toHaveBeenCalledWith([text], false);
      expect(edit).not.toHaveBeenCalled();
    });

    it("a modifier-click on a selected text toggles it instead of editing", () => {
      const { text, edit, select, click } = setup();
      select(text);
      click(text, true);
      expect(edit).not.toHaveBeenCalled();
    });

    it("dragging a selected text does not start editing", () => {
      const { ornate, text, edit, select } = setup();
      select(text);
      const pointer = vi.spyOn(ornate.stage, "getRelativePointerPosition");
      const tool = new SelectTool(ornate);
      tool.onMouseDown(mouseEvent(text));
      pointer.mockReturnValue({ x: 160, y: 160 });
      tool.onMouseUp(mouseEvent(text));
      expect(edit).not.toHaveBeenCalled();
    });

    it("a click on a selected text that is locked does not edit", () => {
      const { text, edit, select, click } = setup({ locked: true });
      select(text);
      click(text);
      expect(edit).not.toHaveBeenCalled();
    });

    it("a click on a selected text in view-only mode does not edit", () => {
      const { ornate, text, edit, select, click } = setup();
      ornate.readOnly = true;
      select(text);
      click(text);
      expect(edit).not.toHaveBeenCalled();
    });

    it("a locked text can't be edited by double-click", () => {
      const { ornate, text, edit } = setup({ locked: true });
      new SelectTool(ornate).onDblClick(mouseEvent(text));
      expect(edit).not.toHaveBeenCalled();
    });

    describe("through the selection box", () => {
      function withBox(textAttrs: Record<string, unknown> = {}) {
        const mocks = setup(textAttrs);
        const { ornate, text, topLayer, setSelectedNodes } = mocks;
        const transformer = new Konva.Group();
        const back = new Konva.Rect({ name: "back", x: 90, y: 90, width: 100, height: 40 });
        transformer.add(back);
        topLayer.add(transformer);
        Object.assign(transformer, { nodes: vi.fn().mockReturnValue([text]), setSelectedNodes });
        (ornate as unknown as { transformer: unknown }).transformer = transformer;
        vi.spyOn(text, "intersects").mockReturnValue(true);
        vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue({ x: 110, y: 110 });
        return { ...mocks, back };
      }

      it("a click on the selected text under the box starts editing", () => {
        const { ornate, text, back, edit } = withBox();
        const tool = new SelectTool(ornate);
        tool.onMouseDown(mouseEvent(back));
        tool.onMouseUp(mouseEvent(back));
        expect(edit).toHaveBeenCalledWith(text);
      });

      it("a click on empty space in the box does not edit", () => {
        const { ornate, text, back, edit } = withBox();
        vi.spyOn(text, "intersects").mockReturnValue(false);
        const tool = new SelectTool(ornate);
        tool.onMouseDown(mouseEvent(back));
        tool.onMouseUp(mouseEvent(back));
        expect(edit).not.toHaveBeenCalled();
      });

      it("a double-click on the box edits the text under the pointer", () => {
        const { ornate, text, back, edit } = withBox();
        new SelectTool(ornate).onDblClick(mouseEvent(back));
        expect(edit).toHaveBeenCalledWith(text);
      });

      it("a locked text under the box can't be edited", () => {
        const { ornate, back, edit } = withBox({ locked: true });
        const tool = new SelectTool(ornate);
        tool.onMouseDown(mouseEvent(back));
        tool.onMouseUp(mouseEvent(back));
        new SelectTool(ornate).onDblClick(mouseEvent(back));
        expect(edit).not.toHaveBeenCalled();
      });
    });
  });

  it("resets gesture state when mouse up hits a transformer anchor", () => {
    const { ornate, topLayer } = mockOrnate();
    const anchor = new Konva.Circle({ name: "top-left_anchor", radius: 4 });
    const tool = new SelectTool(ornate);
    tool.onMouseDown(mouseEvent(anchor));
    tool.onMouseUp(mouseEvent(anchor));
    expect(topLayer.find(".ornate-highlight-area").length).toBe(0);
  });

  describe("press inside the selection box", () => {
    /** A selected polyline with the transformer's "back" box around it, plus another shape. */
    function setup(selectedFrozen = false) {
      const { ornate, rect, setSelectedNodes, mainLayer, topLayer } = mockOrnate();
      const line = new Konva.Line({
        id: "line-1",
        points: [100, 100, 300, 300],
        type: "PATH",
        name: "drawing",
        locked: selectedFrozen,
      });
      mainLayer.add(line);
      const transformer = new Konva.Group();
      const back = new Konva.Rect({ name: "back", x: 100, y: 100, width: 200, height: 200 });
      transformer.add(back);
      topLayer.add(transformer);
      const nodes = vi.fn().mockReturnValue([line]);
      Object.assign(transformer, { nodes, setSelectedNodes });
      (ornate as unknown as { transformer: unknown }).transformer = transformer;
      vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue({ x: 250, y: 120 });
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockReset();
      return { ornate, rect, line, back, setSelectedNodes, topLayer };
    }
    const pointerAt = (ornate: CogniteOrnate, x: number, y: number) => {
      vi.spyOn(ornate.stage, "getRelativePointerPosition").mockReturnValue({ x, y });
      vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue({ x, y });
    };

    it("does not start a marquee and does not clear the selection on a drag", () => {
      const { ornate, back, setSelectedNodes, topLayer } = setup();
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 250, 120);
      tool.onMouseDown(mouseEvent(back));
      expect(topLayer.find(".ornate-highlight-area").length).toBe(0);
      pointerAt(ornate, 280, 150);
      tool.onMouseMove();
      tool.onMouseUp(mouseEvent(back));
      expect(setSelectedNodes).not.toHaveBeenCalled();
    });

    it("selects another shape when a click inside the box lands on it", () => {
      const { ornate, rect, back, setSelectedNodes } = setup();
      // The other shape overlaps the box.
      rect.position({ x: 120, y: 110 });
      vi.spyOn(rect, "intersects").mockReturnValue(true);
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 130, 120);
      tool.onMouseDown(mouseEvent(back));
      tool.onMouseUp(mouseEvent(back));
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], false);
    });

    it("adds the other shape on a modifier-click", () => {
      const { ornate, rect, back, setSelectedNodes } = setup();
      rect.position({ x: 120, y: 110 });
      vi.spyOn(rect, "intersects").mockReturnValue(true);
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 130, 120);
      tool.onMouseDown(mouseEvent(back, true));
      tool.onMouseUp(mouseEvent(back, true));
      expect(setSelectedNodes).toHaveBeenCalledWith([rect], true);
    });

    it("keeps the selection when the click lands on empty space inside the box", () => {
      const { ornate, back, setSelectedNodes } = setup();
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 250, 120);
      tool.onMouseDown(mouseEvent(back));
      tool.onMouseUp(mouseEvent(back));
      expect(setSelectedNodes).not.toHaveBeenCalled();
    });

    it("keeps the selection when the click lands on a shape that is already selected", () => {
      const { ornate, line, back, setSelectedNodes } = setup();
      vi.spyOn(line, "intersects").mockReturnValue(true);
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 200, 200);
      tool.onMouseDown(mouseEvent(back));
      tool.onMouseUp(mouseEvent(back));
      expect(setSelectedNodes).not.toHaveBeenCalled();
    });

    it("a click on one shape of a multi-selection selects only that shape", () => {
      const { ornate, rect, line, back, setSelectedNodes } = setup();
      (ornate.transformer.nodes as ReturnType<typeof vi.fn>).mockReturnValue([line, rect]);
      vi.spyOn(line, "intersects").mockReturnValue(true);
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 200, 200);
      tool.onMouseDown(mouseEvent(back));
      tool.onMouseUp(mouseEvent(back));
      expect(setSelectedNodes).toHaveBeenCalledWith([line], false);
    });

    it("reports a drag of a locked selection once", () => {
      const { ornate, back } = setup(true);
      const fire = vi.spyOn(ornate.stage, "fire");
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 250, 120);
      tool.onMouseDown(mouseEvent(back));
      pointerAt(ornate, 290, 160);
      tool.onMouseMove();
      tool.onMouseMove();
      expect(fire).toHaveBeenCalledTimes(1);
      expect(fire).toHaveBeenCalledWith(
        LOCKED_ATTEMPT_EVENT,
        expect.objectContaining({ item: true })
      );
    });

    it("reports every new drag attempt of a locked selection, not just the first one", () => {
      const { ornate, back } = setup(true);
      const fire = vi.spyOn(ornate.stage, "fire");
      const tool = new SelectTool(ornate);
      for (let attempt = 0; attempt < 3; attempt++) {
        pointerAt(ornate, 250, 120);
        tool.onMouseDown(mouseEvent(back));
        pointerAt(ornate, 290, 160);
        tool.onMouseMove();
        tool.onMouseUp(mouseEvent(back));
      }
      expect(fire.mock.calls.filter(([type]) => type === LOCKED_ATTEMPT_EVENT)).toHaveLength(3);
    });

    it("ends the gesture on release even when the press failed halfway", () => {
      const { ornate, back } = setup(true);
      const tool = new SelectTool(ornate);
      pointerAt(ornate, 250, 120);
      vi.spyOn(ornate.transformer, "nodes").mockImplementation(() => {
        throw new Error("boom");
      });
      expect(() => tool.onMouseDown(mouseEvent(back))).toThrow("boom");
      expect(tool.dragStartPosition).toBeDefined();
      window.dispatchEvent(new MouseEvent("mouseup"));
      expect(tool.dragStartPosition).toBeUndefined();
    });
  });

  describe("marquee selection attachment filtering", () => {
    function setupMarquee(start: { x: number; y: number }, end: { x: number; y: number }) {
      const { ornate, setSelectedNodes, mainLayer } = mockOrnate();
      mainLayer.removeChildren();
      const bg = new Konva.Rect({
        id: "bg",
        x: 0,
        y: 0,
        width: 1000,
        height: 1000,
        unselectable: true,
        preventSerialize: true,
        name: "stage-bg",
      });
      mainLayer.add(bg);

      const dragMarquee = () => {
        vi.spyOn(ornate.stage, "getRelativePointerPosition")
          .mockReset()
          .mockReturnValueOnce(start)
          .mockReturnValue(end);
        const tool = new SelectTool(ornate);
        tool.onMouseDown(mouseEvent(bg));
        tool.onMouseMove();
        tool.onMouseUp(mouseEvent(bg));
      };

      return { ornate, mainLayer, setSelectedNodes, dragMarquee };
    }

    it("a marquee over a sheet, its attached annotations, and its drawing wrapper selects only the sheet", () => {
      const { mainLayer, setSelectedNodes, dragMarquee } = setupMarquee(
        { x: 0, y: 0 },
        { x: 300, y: 300 }
      );
      const sheet = new Konva.Group({
        id: "sheet-1",
        type: "FILE_URL",
        name: "FILE_URL",
        x: 10,
        y: 10,
      });
      sheet.add(new Konva.Rect({ x: 0, y: 0, width: 150, height: 150 }));
      mainLayer.add(sheet);

      const annotation = new Konva.Rect({
        id: "ann-1",
        type: "RECT",
        parentFileId: "sheet-1",
        x: 20,
        y: 20,
        width: 30,
        height: 30,
      });
      mainLayer.add(annotation);

      const wrapper = new Konva.Group({
        id: "drawings-sheet-1",
        type: "GROUP",
        wrapsFileId: "sheet-1",
        x: 10,
        y: 10,
      });
      wrapper.add(new Konva.Rect({ x: 0, y: 0, width: 50, height: 50 }));
      mainLayer.add(wrapper);

      dragMarquee();

      expect(setSelectedNodes).toHaveBeenCalled();
      const selected = setSelectedNodes.mock.calls.at(-1)?.[0] as Konva.Node[];
      const selectedIds = selected.map((n) => n.id());
      expect(selectedIds).toEqual(["sheet-1"]);
    });

    it("a marquee fully inside the sheet still selects the attached annotation rect", () => {
      const { mainLayer, setSelectedNodes, dragMarquee } = setupMarquee(
        { x: 30, y: 30 },
        { x: 80, y: 80 }
      );
      const sheet = new Konva.Group({
        id: "sheet-1",
        type: "FILE_URL",
        name: "FILE_URL",
        x: 0,
        y: 0,
      });
      sheet.add(new Konva.Rect({ x: 0, y: 0, width: 500, height: 500 }));
      mainLayer.add(sheet);

      const annotation = new Konva.Rect({
        id: "ann-1",
        type: "RECT",
        parentFileId: "sheet-1",
        x: 40,
        y: 40,
        width: 30,
        height: 30,
      });
      mainLayer.add(annotation);

      dragMarquee();

      expect(setSelectedNodes).toHaveBeenCalled();
      const selected = setSelectedNodes.mock.calls.at(-1)?.[0] as Konva.Node[];
      const selectedIds = selected.map((n) => n.id());
      expect(selectedIds).toEqual(["ann-1"]);
    });

    it("an attached node whose host is not in the box is still selected", () => {
      const { mainLayer, setSelectedNodes, dragMarquee } = setupMarquee(
        { x: 0, y: 0 },
        { x: 100, y: 100 }
      );
      const sheet = new Konva.Group({
        id: "sheet-remote",
        type: "FILE_URL",
        name: "FILE_URL",
        x: 500,
        y: 500,
      });
      sheet.add(new Konva.Rect({ x: 0, y: 0, width: 200, height: 200 }));
      mainLayer.add(sheet);

      const annotation = new Konva.Rect({
        id: "ann-remote",
        type: "RECT",
        parentFileId: "sheet-remote",
        x: 20,
        y: 20,
        width: 30,
        height: 30,
      });
      mainLayer.add(annotation);

      dragMarquee();

      expect(setSelectedNodes).toHaveBeenCalled();
      const selected = setSelectedNodes.mock.calls.at(-1)?.[0] as Konva.Node[];
      const selectedIds = selected.map((n) => n.id());
      expect(selectedIds).toEqual(["ann-remote"]);
    });

    it("a node with parentAssetShapeId is dropped when its host shape is also hit", () => {
      const { mainLayer, setSelectedNodes, dragMarquee } = setupMarquee(
        { x: 0, y: 0 },
        { x: 200, y: 200 }
      );
      const asset = new Konva.Rect({
        id: "asset-1",
        type: "RECT",
        x: 10,
        y: 10,
        width: 80,
        height: 80,
      });
      mainLayer.add(asset);

      const badge = new Konva.Rect({
        id: "badge-1",
        type: "RECT",
        parentAssetShapeId: "asset-1",
        x: 20,
        y: 20,
        width: 20,
        height: 20,
      });
      mainLayer.add(badge);

      dragMarquee();

      expect(setSelectedNodes).toHaveBeenCalled();
      const selected = setSelectedNodes.mock.calls.at(-1)?.[0] as Konva.Node[];
      const selectedIds = selected.map((n) => n.id());
      expect(selectedIds).toEqual(["asset-1"]);
    });
  });
});
