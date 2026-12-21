import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "@/ornate/ornate";

const rectObj = (id: string, x: number, attrs: Record<string, unknown> = {}) => ({
  className: "Rect",
  attrs: { id, type: "RECT", name: "drawing", x, y: 0, width: 100, height: 100, ...attrs },
});

const SHAPES = [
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

  const loadShapes = () => {
    ornate.import(structuredClone(SHAPES) as never);
    ornate.history.rebase();
  };

  describe("history", () => {
    it("system SAVE_EVENTs never create history entries", () => {
      loadShapes();
      ornate.getNodeById("a")?.x(77);
      ornate.emitSaveEvent();
      ornate.emitSaveEvent({ source: "history" } as never);
      expect(ornate.history.canUndo).toBe(false);
    });

    it("idle open (import + rebase) leaves nothing to undo and emits no extra saves", () => {
      const saves = vi.fn();
      ornate.stage.on(ornate.SAVE_EVENT, saves);
      loadShapes();
      expect(ornate.history.canUndo).toBe(false);
      expect(ornate.history.canRedo).toBe(false);
      expect(saves).not.toHaveBeenCalled();
    });

    it("undo of a deleted shape restores it, and redo removes it again", () => {
      loadShapes();
      ornate.getNodeById("c")?.destroy();
      ornate.emitSaveEvent({ history: "Delete" });
      expect(mainIds(ornate)).toEqual(["a", "b", "d", "e"]);
      ornate.history.undo();
      expect(mainIds(ornate)).toEqual(["a", "b", "c", "d", "e"]);
      ornate.history.redo();
      expect(mainIds(ornate)).toEqual(["a", "b", "d", "e"]);
    });

    it("never changes a locked node on undo, but can flip the lock itself", () => {
      loadShapes();
      const a = ornate.getNodeById("a") as Konva.Node;
      a.x(500);
      ornate.emitSaveEvent({ history: "Move" });

      a.setAttr("locked", true);
      ornate.history.rebase();
      ornate.history.undo();
      expect(ornate.getNodeById("a")?.x()).toBe(500);

      ornate.getNodeById("a")?.setAttr("locked", false);
      ornate.emitSaveEvent({ history: "Unlock" });
      ornate.getNodeById("a")?.setAttr("locked", true);
      ornate.emitSaveEvent({ history: "Lock" });
      ornate.history.undo();
      expect(ornate.getNodeById("a")?.attrs.locked).toBe(false);
    });
  });
});
