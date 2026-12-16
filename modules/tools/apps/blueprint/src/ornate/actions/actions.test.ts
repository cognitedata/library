import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { render } from "@testing-library/react";
import type Konva from "konva";
import { Fragment, createElement } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "../ornate";
import { Rect } from "../shapes";

import { getAttachmentHostId } from "../attachment";
import {
  NOTHING_SELECTED_REASON,
  NOTHING_TO_PASTE_REASON,
  VIEW_ONLY_REASON,
  getActionAvailability,
} from "./availability";
import { clearClipboard, hasClipboardContent } from "./clipboard";
import {
  executeCopy,
  executeCut,
  executeNudge,
  executePaste,
  executeSelectAll,
  executeToggleLock,
} from "./execute";
import { getActionTooltip } from "./ui-meta";

const add = (o: CogniteOrnate, id: string, attrs: Record<string, unknown> = {}) =>
  o.addShape([new Rect({ id, x: 0, y: 0, width: 50, height: 50, ...attrs })]);
const node = (o: CogniteOrnate, id: string) => o.getNodeById(id, { silent: true }) as Konva.Node;
const ids = (o: CogniteOrnate) =>
  o.layers.main
    .getChildren()
    .filter((c) => !c.attrs.preventSerialize)
    .map((c) => c.id());

describe("canvas actions", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("actions-host");
    ornate = new CogniteOrnate({ container: "#actions-host" });
    ornate.history.rebase();
    clearClipboard();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  describe("availability (one predicate for toolbar, menus and shortcuts)", () => {
    it("explains why an action is disabled", () => {
      add(ornate, "a");
      expect(getActionAvailability(ornate, [], "copy")).toEqual({
        enabled: false,
        reason: NOTHING_SELECTED_REASON,
      });
      expect(getActionAvailability(ornate, [], "paste")).toEqual({
        enabled: false,
        reason: NOTHING_TO_PASTE_REASON,
      });
      expect(
        getActionAvailability(ornate, [node(ornate, "a")], "delete", { canDelete: false })
      ).toMatchObject({ enabled: false });
    });

    it("is disabled for every edit in view-only mode", () => {
      add(ornate, "a");
      ornate.readOnly = true;
      for (const action of ["cut", "paste", "delete", "nudge", "front", "lock"] as const) {
        expect(
          getActionAvailability(ornate, [node(ornate, "a")], action, { canDelete: true }),
          action
        ).toEqual({ enabled: false, reason: VIEW_ONLY_REASON });
      }
    });

    it("tooltips read Name (shortcut) and fall back to the reason when disabled", () => {
      expect(getActionTooltip("undo")).toMatch(/^Undo \((⌘|Ctrl\+)Z\)$/);
      const { container } = render(
        createElement(
          Fragment,
          null,
          getActionTooltip("delete", { enabled: false, reason: "View only" })
        )
      );
      expect([...container.querySelectorAll("span > span")].map((l) => l.textContent)).toEqual([
        "Delete",
        "View only",
      ]);
    });
  });

  describe("copy / cut / paste", () => {
    it("pastes copies with new ids, selected, offset, and without lock or zOrder", () => {
      add(ornate, "a", { x: 10, y: 10, locked: true, zOrder: 3 });
      expect(executeCopy(ornate, [node(ornate, "a")])).toBe(1);
      expect(hasClipboardContent()).toBe(true);

      const pasted = executePaste(ornate);
      expect(pasted).toHaveLength(1);
      const copy = pasted[0];
      expect(copy.id()).not.toBe("a");
      expect(copy.attrs.locked).toBeUndefined();
      expect(copy.attrs.zOrder).toBeUndefined();
      expect(copy.x()).toBeGreaterThan(10);
      expect(ornate.transformer.nodes().map((n) => n.id())).toEqual([copy.id()]);
      // The original is untouched and still locked.
      expect(node(ornate, "a").attrs.locked).toBe(true);
      expect(ornate.history.canUndo).toBe(true);
    });

    it("paste is one undo step", () => {
      add(ornate, "a");
      ornate.history.rebase();
      executeCopy(ornate, [node(ornate, "a")]);
      executePaste(ornate);
      expect(ids(ornate)).toHaveLength(2);
      ornate.history.undo();
      expect(ids(ornate)).toEqual(["a"]);
    });

    it("repeated pastes cascade instead of stacking exactly", () => {
      add(ornate, "a");
      executeCopy(ornate, [node(ornate, "a")]);
      const first = executePaste(ornate)[0];
      const second = executePaste(ornate)[0];
      expect(second.x()).toBeGreaterThan(first.x());
    });

    it("three pastes cascade 20 screen px apart from the originals, whatever the zoom", () => {
      add(ornate, "a", { x: 100, y: 100 });
      executeCopy(ornate, [node(ornate, "a")]);
      ornate.stage.scale({ x: 2, y: 2 });
      const xs = [1, 2, 3].map(() => executePaste(ornate)[0].x());
      expect(xs).toEqual([110, 120, 130]);
      expect(new Set(xs).size).toBe(3);
    });

    it("a paste at the pointer lands there, then a new copy restarts the cascade", () => {
      add(ornate, "a", { x: 100, y: 100 });
      executeCopy(ornate, [node(ornate, "a")]);
      const at = executePaste(ornate, { x: 300, y: 400 })[0];
      expect([at.x(), at.y()]).toEqual([300, 400]);
      executeCopy(ornate, [node(ornate, "a")]);
      expect(executePaste(ornate)[0].x()).toBe(120);
    });

    it("cut then paste restores the shapes in place first, then cascades", () => {
      add(ornate, "a", { x: 100, y: 100 });
      executeCut(ornate, [node(ornate, "a")], (nodes, opts) => {
        opts.beforeDelete();
        for (const n of nodes) n.destroy();
      });
      const first = executePaste(ornate)[0];
      const second = executePaste(ornate)[0];
      expect([first.x(), first.y()]).toEqual([100, 100]);
      expect([second.x(), second.y()]).toEqual([120, 120]);
    });

    it("cut copies the movable nodes and deletes them, leaving frozen ones", () => {
      add(ornate, "a");
      add(ornate, "b", { locked: true });
      const deleteNodes = vi.fn((nodes: Konva.Node[], opts: { beforeDelete: () => void }) => {
        opts.beforeDelete();
        for (const n of nodes) n.destroy();
      });
      executeCut(ornate, [node(ornate, "a"), node(ornate, "b")], deleteNodes);
      expect(deleteNodes).toHaveBeenCalledTimes(1);
      expect(deleteNodes.mock.calls[0][0].map((n) => n.id())).toEqual(["a"]);
      expect(hasClipboardContent()).toBe(true);
    });

    it("cut leaves the clipboard alone when the delete is cancelled", () => {
      add(ornate, "a");
      const before = hasClipboardContent();
      executeCut(ornate, [node(ornate, "a")], () => {});
      expect(hasClipboardContent()).toBe(before);
      expect(node(ornate, "a")).toBeTruthy();
    });
  });

  describe("nudge", () => {
    it("moves by screen pixels regardless of zoom, as one undo step", () => {
      add(ornate, "a", { x: 100, y: 100 });
      ornate.history.rebase();
      ornate.stage.scale({ x: 2, y: 2 });
      expect(executeNudge(ornate, [node(ornate, "a")], 10, 0)).toBe(true);
      // 10 screen px at 2x zoom is 5 canvas units.
      expect(node(ornate, "a").x()).toBe(105);
      ornate.history.undo();
      expect(node(ornate, "a").x()).toBe(100);
    });

    it("does nothing for a locked selection", () => {
      add(ornate, "a", { locked: true });
      expect(executeNudge(ornate, [node(ornate, "a")], 1, 0)).toBe(false);
      expect(ornate.history.canUndo).toBe(false);
    });
  });

  describe("select all / lock", () => {
    it("identifies attachment hosts correctly", () => {
      add(ornate, "plain");
      add(ornate, "with-file", { parentFileId: "f-1" });
      add(ornate, "with-asset", { parentAssetShapeId: "a-1" });
      add(ornate, "with-wrapper", { wrapsFileId: "f-2" });

      expect(getAttachmentHostId(node(ornate, "plain"))).toBeUndefined();
      expect(getAttachmentHostId(node(ornate, "with-file"))).toBe("f-1");
      expect(getAttachmentHostId(node(ornate, "with-asset"))).toBe("a-1");
      expect(getAttachmentHostId(node(ornate, "with-wrapper"))).toBe("f-2");
    });

    it("selects top-level units only", () => {
      add(ornate, "a");
      add(ornate, "b");
      add(ornate, "overlay", { parentFileId: "a" });
      const selected = executeSelectAll(ornate).map((n) => n.id());
      expect(selected).toEqual(["a", "b"]);
    });

    it("lock and unlock are named undo steps and only apply to documents", () => {
      add(ornate, "rect");
      expect(executeToggleLock(ornate, [node(ornate, "rect")])).toBe(false);

      ornate.layers.main.add(
        new (class extends (node(ornate, "rect").constructor as typeof Konva.Rect) {})({
          id: "doc",
          type: "FILE_URL",
        })
      );
      const doc = node(ornate, "doc");
      expect(executeToggleLock(ornate, [doc])).toBe(true);
      expect(doc.attrs.locked).toBe(true);
      expect(ornate.history.getState().undoLabel).toBe("Lock");
      expect(executeToggleLock(ornate, [doc])).toBe(false);
      expect(ornate.history.getState().undoLabel).toBe("Unlock");
    });
  });
});
