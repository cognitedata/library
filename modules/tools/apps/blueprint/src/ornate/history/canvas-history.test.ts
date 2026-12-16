import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "../ornate";
import { Rect } from "../shapes";

import { CanvasHistory, HISTORY_MAX_STEPS } from "./canvas-history";

const addRect = (ornate: CogniteOrnate, id: string, attrs: Record<string, unknown> = {}) => {
  ornate.addShape([new Rect({ id, x: 0, y: 0, width: 10, height: 10, ...attrs })]);
};

const mainIds = (ornate: CogniteOrnate) =>
  ornate.layers.main
    .getChildren()
    .filter((c) => !c.attrs.preventSerialize)
    .map((c) => c.id());

describe("CanvasHistory", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("history-host");
    ornate = new CogniteOrnate({ container: "#history-host" });
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.useRealTimers();
  });

  it("undoes and redoes an added shape", () => {
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    expect(ornate.history.canUndo).toBe(true);

    ornate.history.undo();
    expect(mainIds(ornate)).toEqual([]);
    expect(ornate.history.canRedo).toBe(true);

    ornate.history.redo();
    expect(mainIds(ornate)).toEqual(["a"]);
    expect(ornate.getNodeById("a", { silent: true })?.attrs.type).toBe("RECT");
  });

  it("removes a host's decorations when undo/redo removes the host", () => {
    const tint = () =>
      new Konva.Rect({
        id: "ts-rule-tint-a",
        preventSerialize: true,
        decorationOf: "a",
        decorationRank: 0,
      });
    const hasTint = () => ornate.layers.main.findOne("#ts-rule-tint-a") !== undefined;

    // Undo of the add removes the host.
    addRect(ornate, "a");
    ornate.layers.main.add(tint());
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.history.undo();
    expect(mainIds(ornate)).toEqual([]);
    expect(hasTint()).toBe(false);

    // Redo restores the host; a tint added afterwards is removed again by the next undo.
    ornate.history.redo();
    ornate.layers.main.add(tint());
    expect(hasTint()).toBe(true);
    ornate.history.undo();
    expect(hasTint()).toBe(false);
  });

  it("restores a deleted shape with its attributes and draw position", () => {
    addRect(ornate, "a", { x: 5 });
    addRect(ornate, "b", { x: 7 });
    addRect(ornate, "c", { x: 9 });
    ornate.history.rebase();

    ornate.getNodeById("b")?.destroy();
    ornate.emitSaveEvent({ history: "Delete" });
    expect(mainIds(ornate)).toEqual(["a", "c"]);

    ornate.history.undo();
    expect(mainIds(ornate)).toEqual(["a", "b", "c"]);
    expect(ornate.getNodeById("b")?.x()).toBe(7);
  });

  it("undoes attribute changes and preserves unrelated attrs (three-way)", () => {
    addRect(ornate, "a");
    ornate.history.rebase();
    ornate.getNodeById("a")?.x(40);
    ornate.emitSaveEvent({ history: "Move" });
    // an unrelated change made later by the system
    ornate.getNodeById("a")?.setAttr("note", "keep-me");

    ornate.history.undo();
    expect(ornate.getNodeById("a")?.x()).toBe(0);
    expect(ornate.getNodeById("a")?.getAttr("note")).toBe("keep-me");
  });

  it("restores draw order", () => {
    addRect(ornate, "a");
    addRect(ornate, "b");
    addRect(ornate, "c");
    ornate.history.rebase();
    ornate.getNodeById("a")?.moveToTop();
    ornate.emitSaveEvent({ history: "Bring to front" });
    expect(mainIds(ornate)).toEqual(["b", "c", "a"]);

    ornate.history.undo();
    expect(mainIds(ornate)).toEqual(["a", "b", "c"]);
    ornate.history.redo();
    expect(mainIds(ornate)).toEqual(["b", "c", "a"]);
  });

  it("undoes and redoes on a canvas that has several nodes sharing one id (real diagrams do)", () => {
    addRect(ornate, "dup");
    addRect(ornate, "dup");
    addRect(ornate, "a");
    ornate.history.rebase();

    addRect(ornate, "z");
    ornate.emitSaveEvent({ history: "Draw" });
    expect(ornate.history.undo()).toBe(true);
    expect(mainIds(ornate)).toEqual(["dup", "dup", "a"]);
    // The step must not have failed (a failure clears both stacks).
    expect(ornate.history.canRedo).toBe(true);
    expect(ornate.history.redo()).toBe(true);
    expect(mainIds(ornate)).toEqual(["dup", "dup", "a", "z"]);
  });

  it("a file card and its drawing wrapper Group share an id: undoing a drawing leaves the card alone", () => {
    // Stand-in for the FILE_URL card (the real one is a Konva.Group with many attrs).
    const card = new Konva.Rect({ id: "file-1", type: "RECT", x: 40, y: 60, fileName: "a.pdf" });
    ornate.layers.main.add(card);
    ornate.history.rebase();

    // First drawing on that file creates the wrapper Group with the file's id.
    const wrapper = new Konva.Group({ id: "file-1", type: "GROUP" });
    ornate.layers.main.add(wrapper);
    ornate.groups["file-1"] = wrapper;
    wrapper.add(new Konva.Rect({ id: "drawn", type: "RECT", width: 5, height: 5 }));
    ornate.emitSaveEvent({ history: "Draw rectangle" });

    expect(ornate.history.undo()).toBe(true);
    expect(card.attrs).toMatchObject({ x: 40, y: 60, fileName: "a.pdf", type: "RECT" });
    expect(ornate.getNodeById("drawn", { silent: true })).toBeUndefined();
    expect(ornate.history.canRedo).toBe(true);

    expect(ornate.history.redo()).toBe(true);
    expect(card.attrs).toMatchObject({ x: 40, y: 60, fileName: "a.pdf", type: "RECT" });
    expect(ornate.getNodeById("drawn")?.getParent()?.attrs.type).toBe("GROUP");
    // The drawn shape is selected; the wrapper (same id as the card) is not.
    expect(ornate.transformer.nodes().map((n) => n.attrs.id)).toEqual(["drawn"]);
  });

  it("restores nested group children into their group", () => {
    const group = new Konva.Group({ id: "g", type: "GROUP" });
    ornate.layers.main.add(group);
    group.add(new Konva.Rect({ id: "child", type: "RECT", width: 5, height: 5 }));
    ornate.history.rebase();

    ornate.getNodeById("child")?.destroy();
    ornate.emitSaveEvent({ history: "Delete" });
    ornate.history.undo();
    expect(ornate.getNodeById("child")?.getParent()?.id()).toBe("g");
  });

  describe("what undo and redo select", () => {
    const selectedIds = (o: CogniteOrnate) => o.transformer.nodes().map((n) => n.id());

    it("undoing a delete selects the restored shape", () => {
      addRect(ornate, "a");
      addRect(ornate, "b");
      ornate.history.rebase();
      ornate.getNodeById("b")?.destroy();
      ornate.emitSaveEvent({ history: "Delete" });

      ornate.history.undo();
      expect(selectedIds(ornate)).toEqual(["b"]);
    });

    it("undoing and redoing a move select the moved shape", () => {
      addRect(ornate, "a");
      addRect(ornate, "b");
      ornate.history.rebase();
      ornate.getNodeById("a")?.x(40);
      ornate.emitSaveEvent({ history: "Move" });
      ornate.transformer.setSelectedNodes([]);

      ornate.history.undo();
      expect(selectedIds(ornate)).toEqual(["a"]);
      ornate.transformer.setSelectedNodes([]);
      ornate.history.redo();
      expect(selectedIds(ornate)).toEqual(["a"]);
    });

    it("undoing a style change leaves the selection as it is", () => {
      addRect(ornate, "a");
      addRect(ornate, "b");
      ornate.history.rebase();
      ornate.getNodeById("a")?.setAttr("fill", "#ff0000");
      ornate.emitSaveEvent({ history: "Change style" });
      ornate.transformer.setSelectedNodes([ornate.getNodeById("b") as never]);

      ornate.history.undo();
      expect(ornate.getNodeById("a")?.attrs.fill).not.toBe("#ff0000");
      expect(selectedIds(ornate)).toEqual(["b"]);
      ornate.history.redo();
      expect(selectedIds(ornate)).toEqual(["b"]);
    });

    it("undoing a lock change leaves the selection as it is", () => {
      addRect(ornate, "a");
      addRect(ornate, "b");
      ornate.history.rebase();
      ornate.getNodeById("a")?.setAttr("locked", true);
      ornate.emitSaveEvent({ history: "Lock" });
      ornate.transformer.setSelectedNodes([]);

      ornate.history.undo();
      expect(selectedIds(ornate)).toEqual([]);
    });

    it("undoing a draw leaves nothing stale selected", () => {
      addRect(ornate, "a");
      ornate.history.rebase();
      addRect(ornate, "z");
      ornate.emitSaveEvent({ history: "Draw" });
      ornate.transformer.setSelectedNodes([
        ornate.getNodeById("a") as never,
        ornate.getNodeById("z") as never,
      ]);

      ornate.history.undo();
      expect(mainIds(ornate)).toEqual(["a"]);
      expect(selectedIds(ornate)).toEqual(["a"]);
    });

    it("redoing a draw selects the redrawn shape", () => {
      addRect(ornate, "a");
      ornate.emitSaveEvent({ history: "Draw" });
      ornate.history.undo();
      ornate.history.redo();
      expect(selectedIds(ornate)).toEqual(["a"]);
    });
  });

  it("clears redo when a new step is recorded", () => {
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.history.undo();
    expect(ornate.history.canRedo).toBe(true);
    addRect(ornate, "b");
    ornate.emitSaveEvent({ history: "Draw" });
    expect(ornate.history.canRedo).toBe(false);
  });

  it("does not record system saves", async () => {
    vi.useFakeTimers();
    addRect(ornate, "a");
    ornate.emitSaveEvent();
    vi.runAllTimers();
    expect(ornate.history.canUndo).toBe(false);

    // a later user step diffs against the post-system baseline
    ornate.getNodeById("a")?.x(10);
    ornate.emitSaveEvent({ history: "Move" });
    ornate.history.undo();
    expect(mainIds(ornate)).toEqual(["a"]);
    expect(ornate.getNodeById("a")?.x()).toBe(0);
  });

  describe("user edit listener", () => {
    it("fires for a recorded user step, not for system saves, no-op commits or undo", () => {
      vi.useFakeTimers();
      const listener = vi.fn();
      ornate.history.setUserEditListener(listener);

      addRect(ornate, "system");
      ornate.emitSaveEvent();
      vi.runAllTimers();
      expect(ornate.history.commit("Nothing")).toBe(false);
      expect(listener).not.toHaveBeenCalled();

      addRect(ornate, "user");
      ornate.emitSaveEvent({ history: "Draw" });
      expect(listener).toHaveBeenCalledTimes(1);

      ornate.history.undo();
      expect(listener).toHaveBeenCalledTimes(1);
    });
  });

  it("emits no history entry when nothing changed", () => {
    expect(ornate.history.commit("Move")).toBe(false);
    expect(ornate.history.canUndo).toBe(false);
  });

  it("coalesces repeated same-label steps within the window", () => {
    let t = 1000;
    ornate.history = new CanvasHistory(ornate, { now: () => t });
    ornate.history.rebase();
    addRect(ornate, "a");
    ornate.history.rebase();

    ornate.getNodeById("a")?.x(1);
    ornate.history.commit("Nudge");
    t += 200;
    ornate.getNodeById("a")?.x(2);
    ornate.history.commit("Nudge");
    expect(ornate.history.size.undo).toBe(1);

    t += 5000;
    ornate.getNodeById("a")?.x(3);
    ornate.history.commit("Nudge");
    expect(ornate.history.size.undo).toBe(2);

    ornate.history.undo();
    expect(ornate.getNodeById("a")?.x()).toBe(2);
    ornate.history.undo();
    expect(ornate.getNodeById("a")?.x()).toBe(0);
  });

  it("caps the stack at the configured number of steps", () => {
    addRect(ornate, "a");
    ornate.history.rebase();
    for (let i = 1; i <= HISTORY_MAX_STEPS + 20; i++) {
      ornate.getNodeById("a")?.x(i);
      ornate.history.commit(`Step ${i}`);
    }
    expect(ornate.history.size.undo).toBe(HISTORY_MAX_STEPS);
  });

  it("reports the undo depth: up on a step, down on undo, 0 after a barrier", () => {
    expect(ornate.history.getState().undoDepth).toBe(0);
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    addRect(ornate, "b");
    ornate.emitSaveEvent({ history: "Draw b" });
    expect(ornate.history.getState().undoDepth).toBe(2);
    ornate.history.undo();
    expect(ornate.history.getState().undoDepth).toBe(1);
    ornate.history.redo();
    expect(ornate.history.getState().undoDepth).toBe(2);
    ornate.history.barrier();
    expect(ornate.history.getState().undoDepth).toBe(0);
  });

  it("barrier clears both stacks", () => {
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.history.undo();
    ornate.history.barrier();
    expect(ornate.history.canUndo).toBe(false);
    expect(ornate.history.canRedo).toBe(false);
  });

  it("reset() acts as a barrier", () => {
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.reset();
    expect(ornate.history.canUndo).toBe(false);
  });

  it("is disabled for read-only canvases", () => {
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.setReadOnly(true);
    expect(ornate.history.canUndo).toBe(false);
    expect(ornate.history.undo()).toBe(false);
    expect(mainIds(ornate)).toEqual(["a"]);
  });

  it("notifies subscribers with stable state identity between changes", () => {
    const listener = vi.fn();
    ornate.history.subscribe(listener);
    const before = ornate.history.getState();
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    const after = ornate.history.getState();
    expect(listener).toHaveBeenCalledTimes(1);
    expect(after).not.toBe(before);
    expect(after.undoLabel).toBe("Draw");
    expect(ornate.history.getState()).toBe(after);
  });

  it("round-trips external metadata via the adapter", () => {
    let suppressed: string[] = [];
    const applied: unknown[] = [];
    ornate.history.setAdapter({
      captureMeta: () => [...suppressed],
      applyMeta: (meta) => {
        suppressed = [...(meta as string[])];
        applied.push(meta);
      },
    });
    ornate.history.rebase();
    addRect(ornate, "a");
    ornate.history.rebase();

    ornate.getNodeById("a")?.destroy();
    suppressed = ["ann-1"];
    ornate.emitSaveEvent({ history: "Delete" });

    ornate.history.undo();
    expect(suppressed).toEqual([]);
    ornate.history.redo();
    expect(suppressed).toEqual(["ann-1"]);
  });

  it("fires a system save (not a history step) after undo", () => {
    const listener = vi.fn();
    ornate.stage.on(ornate.SAVE_EVENT, listener);
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    listener.mockClear();
    ornate.history.undo();
    expect(listener).toHaveBeenCalledTimes(1);
    expect(ornate.history.canUndo).toBe(false);
    expect(ornate.history.canRedo).toBe(true);
  });
  describe("batches", () => {
    it("records a batch of three adds as one step; undo removes all, redo restores all", () => {
      ornate.history.beginBatch("Add time series");
      for (const id of ["a", "b", "c"]) {
        addRect(ornate, id);
        ornate.emitSaveEvent({ history: "Add time series" });
      }
      expect(ornate.history.canUndo).toBe(false);
      ornate.history.endBatch();

      expect(ornate.history.getState().undoLabel).toBe("Add time series");
      ornate.history.undo();
      expect(mainIds(ornate)).toEqual([]);
      expect(ornate.history.canUndo).toBe(false);
      ornate.history.redo();
      expect(mainIds(ornate)).toEqual(["a", "b", "c"]);
    });

    it("commits nested batches once, at the outermost end", () => {
      ornate.history.beginBatch("Outer");
      ornate.history.beginBatch("Inner");
      addRect(ornate, "a");
      expect(ornate.history.endBatch()).toBe(false);
      addRect(ornate, "b");
      expect(ornate.history.endBatch()).toBe(true);
      expect(ornate.history.getState().undoLabel).toBe("Outer");
      ornate.history.undo();
      expect(mainIds(ornate)).toEqual([]);
      expect(ornate.history.canUndo).toBe(false);
    });

    it("does not lose batched changes to a system rebase", () => {
      vi.useFakeTimers();
      ornate.history.beginBatch("Add");
      addRect(ornate, "a");
      ornate.emitSaveEvent();
      vi.advanceTimersByTime(60_000);
      ornate.history.endBatch();
      expect(ornate.history.canUndo).toBe(true);
    });

    it("closes an open batch on undo, so the work so far is one step", () => {
      addRect(ornate, "keep");
      ornate.emitSaveEvent({ history: "Draw" });
      ornate.history.beginBatch("Add");
      addRect(ornate, "x");
      addRect(ornate, "y");
      ornate.history.undo();
      expect(mainIds(ornate)).toEqual(["keep"]);
      // The batch is closed: later commits record normally.
      addRect(ornate, "z");
      ornate.emitSaveEvent({ history: "Draw" });
      expect(ornate.history.getState().undoLabel).toBe("Draw");
      expect(ornate.history.endBatch()).toBe(false);
    });
  });

  describe("step effects", () => {
    const recordDraw = (id = "a") => {
      addRect(ornate, id);
      ornate.emitSaveEvent({ history: "Draw" });
    };

    it("runs onRedo on redo, not on undo, and again after every undo + redo", () => {
      recordDraw();
      const onRedo = vi.fn();
      expect(ornate.history.attachToLastStep({ onRedo })).toBe(true);

      ornate.history.undo();
      expect(onRedo).not.toHaveBeenCalled();
      ornate.history.redo();
      expect(onRedo).toHaveBeenCalledTimes(1);
      ornate.history.undo();
      ornate.history.redo();
      expect(onRedo).toHaveBeenCalledTimes(2);
    });

    it("sees the redone step in undoDepth when onRedo runs", () => {
      recordDraw();
      let depth = -1;
      ornate.history.attachToLastStep({
        onRedo: () => {
          depth = ornate.history.getState().undoDepth;
        },
      });
      ornate.history.undo();
      ornate.history.redo();
      expect(depth).toBe(1);
    });

    it("returns false when there is no step to attach to", () => {
      expect(ornate.history.attachToLastStep({ onRedo: vi.fn() })).toBe(false);
    });

    it("keeps history usable when onRedo throws", () => {
      recordDraw();
      ornate.history.attachToLastStep({
        onRedo: () => {
          throw new Error("boom");
        },
      });
      ornate.history.undo();
      expect(() => ornate.history.redo()).not.toThrow();
      expect(mainIds(ornate)).toEqual(["a"]);
      expect(ornate.history.undo()).toBe(true);
      expect(mainIds(ornate)).toEqual([]);
    });
  });

  describe("adoptSystemNodes", () => {
    it("adopted nodes do not appear in the next commit's diff", () => {
      addRect(ornate, "doc", { type: "FILE_URL", x: 10, y: 10 });
      ornate.history.rebase();

      // System adds an annotation rect
      addRect(ornate, "ann", { type: "RECT", parentFileId: "doc", x: 20, y: 20 });
      const annNode = ornate.getNodeById("ann")!;
      ornate.history.adoptSystemNodes([annNode]);

      // User moves doc
      ornate.getNodeById("doc")?.x(50);
      ornate.emitSaveEvent({ history: "Move" });

      // Diff should only have doc, not ann as added
      expect(ornate.history.canUndo).toBe(true);
      ornate.history.undo();

      // After undo, ann is NOT removed (because it wasn't added by Move), and doc moved back
      expect(ornate.getNodeById("doc")?.x()).toBe(10);
      expect(ornate.getNodeById("ann")).toBeDefined();
    });

    it("committing a move straight after adopt moves the adopted rect back on undo", () => {
      addRect(ornate, "doc", { type: "FILE_URL", x: 10, y: 10 });
      ornate.history.rebase();

      addRect(ornate, "ann", { type: "RECT", parentFileId: "doc", x: 20, y: 20 });
      const annNode = ornate.getNodeById("ann")!;
      ornate.history.adoptSystemNodes([annNode]);

      // User moves doc by +40
      const doc = ornate.getNodeById("doc")!;
      doc.x(50);
      annNode.x(60); // cascade moved annNode as well
      ornate.emitSaveEvent({ history: "Move" });

      // Undo Move
      ornate.history.undo();
      expect(doc.x()).toBe(10);
      expect(annNode.x()).toBe(20);

      // Redo Move
      ornate.history.redo();
      expect(doc.x()).toBe(50);
      expect(annNode.x()).toBe(60);
    });

    it("preserves parent container for nested nodes inside a group on undo", () => {
      const group = new Konva.Group({ id: "group-1" });
      ornate.layers.main.add(group);
      ornate.history.rebase();

      // System adds an annotation rect nested inside the group
      const nestedRect = new Konva.Rect({ id: "nested-ann", type: "RECT", x: 15, y: 15 });
      group.add(nestedRect);
      ornate.history.adoptSystemNodes([nestedRect]);

      // User creates a standalone rect
      addRect(ornate, "user-rect", { type: "RECT", x: 50, y: 50 });
      ornate.emitSaveEvent({ history: "Add user rect" });

      // Undo the user action
      ornate.history.undo();

      // nestedRect must still have group-1 as its parent, not ejected to main layer
      expect(nestedRect.getParent()).toBe(group);
      expect(ornate.getNodeById("nested-ann")?.getParent()?.id()).toBe("group-1");
    });
  });
});
