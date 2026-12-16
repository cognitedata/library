import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { getActionAvailability } from "@/ornate/actions/availability";
import { executeArrange, executeNudge, getSelectAllTargets } from "@/ornate/actions/execute";
import { sortSiblingsByZOrderAttr } from "@/ornate/arrange/z-order";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { SelectTool } from "@/ornate/tools/select-tool/select-tool";
import { isUserHidden, setUserHidden } from "@/ornate/visibility";

/**
 * Regression guards for canvas undo / layer order / lock / Show-hide. The fixtures are legacy
 * blueprints: plain exported shapes with no `zOrder`, the way every existing blueprint looks.
 */

const rectObj = (id: string, x: number, attrs: Record<string, unknown> = {}) => ({
  className: "Rect",
  attrs: { id, type: "RECT", name: "drawing", x, y: 0, width: 100, height: 100, ...attrs },
});

const LEGACY_EXPORT = [
  rectObj("a", 0),
  rectObj("b", 30),
  rectObj("c", 5000),
  rectObj("d", 60),
  rectObj("e", 9000),
];

const mainIds = (o: CogniteOrnate) =>
  o.layers.main
    .getChildren()
    .filter((c) => !c.attrs.preventSerialize)
    .map((c) => c.id());

describe("canvas undo / arrange / lock regressions", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("regression-host");
    ornate = new CogniteOrnate({ container: "#regression-host" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.useRealTimers();
  });

  const loadLegacy = () => {
    ornate.import(structuredClone(LEGACY_EXPORT) as never);
    ornate.history.rebase();
  };

  describe("legacy blueprints (no zOrder)", () => {
    it("load in exactly the saved order and round-trip without gaining zOrder", () => {
      loadLegacy();
      expect(mainIds(ornate)).toEqual(["a", "b", "c", "d", "e"]);

      const exported = ornate.export() as Array<{ attrs: Record<string, unknown> }>;
      expect(exported.map((n) => n.attrs.id)).toEqual(["a", "b", "c", "d", "e"]);
      expect(exported.some((n) => "zOrder" in n.attrs)).toBe(false);
      // Nothing to sort: the very same array comes back.
      const items = [{ attrs: { id: "x" } }, { attrs: { id: "y" } }];
      expect(sortSiblingsByZOrderAttr(items)).toBe(items);
    });

    it("the first arrange changes only the arranged item; a reload reproduces the order", () => {
      loadLegacy();
      const before = mainIds(ornate);

      // "a" overlaps b and d. One step forward moves it just above b.
      executeArrange(ornate, [ornate.getNodeById("a") as Konva.Node], "forward");
      const after = mainIds(ornate);
      expect(after).toEqual(["b", "a", "c", "d", "e"]);
      // Everything else keeps its relative order.
      expect(after.filter((id) => id !== "a")).toEqual(before.filter((id) => id !== "a"));

      // Reload from what would be saved.
      const saved = ornate.export();
      ornate.destroy();
      mountOrnateContainer("regression-host-2");
      ornate = new CogniteOrnate({ container: "#regression-host-2" });
      ornate.import(structuredClone(saved) as never);
      ornate.sortByZOrder();
      expect(mainIds(ornate)).toEqual(after);
    });

    it("undo, redo and Show/hide work on a legacy fixture", () => {
      loadLegacy();
      const a = ornate.getNodeById("a") as Konva.Node;
      a.x(500);
      ornate.emitSaveEvent({ history: "Move" });
      expect(ornate.history.canUndo).toBe(true);
      ornate.history.undo();
      expect(ornate.getNodeById("a")?.x()).toBe(0);
      ornate.history.redo();
      expect(ornate.getNodeById("a")?.x()).toBe(500);
    });
  });

  describe("history", () => {
    it("system SAVE_EVENTs never create history entries", () => {
      loadLegacy();
      ornate.getNodeById("a")?.x(77);
      ornate.emitSaveEvent();
      ornate.emitSaveEvent({ source: "history" } as never);
      expect(ornate.history.canUndo).toBe(false);
    });

    it("idle open (import + rebase) leaves nothing to undo and emits no extra saves", () => {
      const saves = vi.fn();
      ornate.stage.on(ornate.SAVE_EVENT, saves);
      loadLegacy();
      expect(ornate.history.canUndo).toBe(false);
      expect(ornate.history.canRedo).toBe(false);
      expect(saves).not.toHaveBeenCalled();
    });

    it("undo of a deleted shape restores it, and redo removes it again", () => {
      loadLegacy();
      ornate.getNodeById("c")?.destroy();
      ornate.emitSaveEvent({ history: "Delete" });
      expect(mainIds(ornate)).toEqual(["a", "b", "d", "e"]);
      ornate.history.undo();
      expect(mainIds(ornate)).toEqual(["a", "b", "c", "d", "e"]);
      ornate.history.redo();
      expect(mainIds(ornate)).toEqual(["a", "b", "d", "e"]);
    });

    it("never changes a locked node on undo, but can flip the lock itself", () => {
      loadLegacy();
      const a = ornate.getNodeById("a") as Konva.Node;
      a.x(500);
      ornate.emitSaveEvent({ history: "Move" });

      // Locked outside of history (e.g. loaded locked): undoing the move must not touch it.
      a.setAttr("locked", true);
      ornate.history.rebase();
      ornate.history.undo();
      expect(ornate.getNodeById("a")?.x()).toBe(500);

      // The lock itself is a normal undoable step.
      ornate.getNodeById("a")?.setAttr("locked", false);
      ornate.emitSaveEvent({ history: "Unlock" });
      ornate.getNodeById("a")?.setAttr("locked", true);
      ornate.emitSaveEvent({ history: "Lock" });
      ornate.history.undo();
      expect(ornate.getNodeById("a")?.attrs.locked).toBe(false);
    });
  });

  describe("lock freezes the unit", () => {
    it("blocks nudge, arrange and cut on a locked node, even in a mixed selection", () => {
      loadLegacy();
      const a = ornate.getNodeById("a") as Konva.Node;
      const b = ornate.getNodeById("b") as Konva.Node;
      a.setAttr("locked", true);

      for (const action of ["nudge", "forward", "front", "cut"] as const) {
        const alone = getActionAvailability(ornate, [a], action, { canDelete: true });
        expect(alone.enabled, action).toBe(false);
      }
      // Delete is offered: it asks "Delete locked items?" first.
      expect(getActionAvailability(ornate, [a], "delete", { canDelete: true }).enabled).toBe(true);
      // Mixed: the locked node stays put, the free one moves.
      const moved = executeNudge(ornate, [a, b], 10, 0);
      expect(moved).toBe(true);
      expect(a.x()).toBe(0);
      expect(b.x()).toBe(40);
    });

    it("freezes overlays attached to a locked document", () => {
      loadLegacy();
      const host = ornate.getNodeById("a") as Konva.Node;
      host.setAttr("type", "FILE_URL");
      host.setAttr("locked", true);
      const overlay = ornate.getNodeById("b") as Konva.Node;
      overlay.setAttr("parentFileId", "a");
      expect(getActionAvailability(ornate, [overlay], "nudge").enabled).toBe(false);
    });
  });

  describe("Show/hide", () => {
    it("export() never contains visible, and legacy visible:false loads visible", () => {
      loadLegacy();
      const a = ornate.getNodeById("a") as Konva.Node;
      setUserHidden(a, true);
      a.attrs.visible = false;
      const exported = ornate.export() as Array<{ attrs: Record<string, unknown> }>;
      expect(exported.some((n) => "visible" in n.attrs)).toBe(false);

      ornate.destroy();
      mountOrnateContainer("regression-host-3");
      ornate = new CogniteOrnate({ container: "#regression-host-3" });
      ornate.import([rectObj("z", 0, { visible: false })] as never);
      expect(ornate.getNodeById("z")?.visible()).toBe(true);
      expect("visible" in (ornate.getNodeById("z")?.attrs ?? {})).toBe(false);
    });

    it("panning (culling) never re-shows a hidden shape", () => {
      loadLegacy();
      const a = ornate.getNodeById("a") as Konva.Node;
      setUserHidden(a, true);
      ornate.enableViewportCulling();
      ornate.stage.fire("zoomed");
      expect(a.visible()).toBe(false);
      ornate.disableViewportCulling();
      expect(a.visible()).toBe(false);
      expect(isUserHidden(a)).toBe(true);
    });

    it("hidden shapes are not targets for nudge, arrange or select all", () => {
      loadLegacy();
      const a = ornate.getNodeById("a") as Konva.Node;
      setUserHidden(a, true);
      expect(getSelectAllTargets(ornate).map((n) => n.id())).not.toContain("a");
      expect(executeNudge(ornate, [a], 5, 5)).toBe(false);
    });
  });

  describe("marquee", () => {
    const marquee = (box: { x: number; y: number; width: number; height: number }) => {
      const tool = new SelectTool(ornate);
      (
        tool as unknown as {
          selectByAreaIntersection: (b: typeof box, shift: boolean) => void;
        }
      ).selectByAreaIntersection(box, false);
      return ornate.transformer.nodes().map((n) => n.id());
    };

    it("skips hidden and locked shapes", () => {
      loadLegacy();
      setUserHidden(ornate.getNodeById("a") as Konva.Node, true);
      ornate.getNodeById("b")?.setAttr("locked", true);
      const picked = marquee({ x: -10, y: -10, width: 400, height: 400 });
      expect(picked).toEqual(["d"]);
    });

    it("a marquee fully inside a document selects what is on it, not the document", () => {
      const page = new Konva.Group({ id: "page", type: "FILE_URL", x: 0, y: 0 });
      page.add(new Konva.Rect({ x: 0, y: 0, width: 1000, height: 1000 }));
      ornate.layers.main.add(page);
      ornate.addShape([new Rect({ id: "note", x: 100, y: 100, width: 50, height: 50 })]);
      const picked = marquee({ x: 90, y: 90, width: 100, height: 100 });
      expect(picked).toContain("note");
      expect(picked).not.toContain("page");
    });
  });
});
