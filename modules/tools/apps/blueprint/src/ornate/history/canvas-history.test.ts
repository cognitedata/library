import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { CogniteOrnate } from "../ornate";
import { Rect } from "../shapes";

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

  it("removes a host's decorations when undo removes the host", () => {
    addRect(ornate, "a");
    ornate.layers.main.add(
      new Konva.Rect({
        id: "ts-rule-tint-a",
        preventSerialize: true,
        decorationOf: "a",
        decorationRank: 0,
      })
    );
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.history.undo();
    expect(mainIds(ornate)).toEqual([]);
    expect(ornate.layers.main.findOne("#ts-rule-tint-a")).toBeUndefined();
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

  it("clears redo stack when a new edit is committed after undo", () => {
    addRect(ornate, "a");
    ornate.emitSaveEvent({ history: "Draw" });
    ornate.history.undo();
    expect(ornate.history.canRedo).toBe(true);

    addRect(ornate, "b");
    ornate.emitSaveEvent({ history: "Draw" });
    expect(ornate.history.canRedo).toBe(false);
    expect(mainIds(ornate)).toEqual(["b"]);
  });
});
