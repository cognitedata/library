import Konva from "konva";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { HISTORY_LABELS } from "../history/labels";

import {
  applyStyleToNodes,
  diffStyle,
  readNodeStyle,
  styleFamilyOfSelection,
  styleFamilyOfTool,
} from "./style";

function makeOrnate(readOnly = false) {
  const stage = new Konva.Stage({
    container: document.createElement("div"),
    width: 100,
    height: 100,
  });
  const main = new Konva.Layer();
  stage.add(main);
  return {
    stage,
    main,
    ornate: {
      layers: { main },
      readOnly,
      emitSaveEvent: vi.fn(),
      updateDefaultStyleAttribute: vi.fn(),
    } as unknown as Parameters<typeof applyStyleToNodes>[0],
  };
}

const add = (layer: Konva.Layer, node: Konva.Shape | Konva.Group) => {
  layer.add(node);
  return node;
};

describe("style helpers", () => {
  it("diffStyle keeps only changed properties", () => {
    expect(
      diffStyle({ fill: "a", stroke: "b" }, { fill: "a", stroke: "c", strokeWidth: 4 })
    ).toEqual({
      stroke: "c",
      strokeWidth: 4,
    });
  });

  it("path and line tools share the line family", () => {
    expect(styleFamilyOfTool("PATH")).toBe("line");
    expect(styleFamilyOfTool("LINE")).toBe("line");
    expect(styleFamilyOfTool("RECT")).toBe("shape");
    expect(styleFamilyOfTool("SELECT")).toBeNull();
  });
});

describe("applyStyleToNodes", () => {
  let env: ReturnType<typeof makeOrnate>;
  beforeEach(() => {
    env = makeOrnate();
  });

  const rect = (attrs: Record<string, unknown> = {}) =>
    add(
      env.main,
      new Konva.Rect({
        id: `r${Math.random()}`,
        type: "RECT",
        userGenerated: true,
        fill: "red",
        stroke: "black",
        strokeWidth: 2,
        ...attrs,
      })
    );
  const line = (attrs: Record<string, unknown> = {}) =>
    add(
      env.main,
      new Konva.Line({
        id: `l${Math.random()}`,
        type: "LINE",
        userGenerated: true,
        points: [0, 0, 10, 10],
        stroke: "black",
        strokeWidth: 2,
        ...attrs,
      })
    );

  it("writes the changed props to every selected shape as one undo step", () => {
    const a = rect();
    const b = rect({ fill: "green" });
    const n = applyStyleToNodes(env.ornate, [a, b], { stroke: "blue" });
    expect(n).toBe(2);
    expect(a.attrs.stroke).toBe("blue");
    expect(b.attrs.stroke).toBe("blue");
    expect(b.attrs.fill).toBe("green");
    expect(env.ornate.emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(env.ornate.emitSaveEvent).toHaveBeenCalledWith({ history: HISTORY_LABELS.style });
  });

  it("styles paths/lines with stroke and thickness but never fill", () => {
    const l = line();
    applyStyleToNodes(env.ornate, [l], { stroke: "blue", strokeWidth: 9, fill: "yellow" });
    expect(l.attrs.stroke).toBe("blue");
    expect(l.attrs.strokeWidth).toBe(9);
    expect(l.attrs.fill).toBeUndefined();
  });

  it("converts the text font size to a number", () => {
    const t = add(
      env.main,
      new Konva.Text({
        id: "t",
        type: "TEXT",
        userGenerated: true,
        text: "hi",
        fontSize: 12,
        fill: "black",
      })
    );
    applyStyleToNodes(env.ornate, [t], { fontSize: "30", stroke: "blue" });
    expect(t.attrs.fontSize).toBe(30);
    expect(t.attrs.stroke).toBeUndefined();
  });

  it("skips locked shapes and records nothing when nothing changed", () => {
    const locked = rect({ locked: true });
    expect(applyStyleToNodes(env.ornate, [locked], { fill: "blue" })).toBe(0);
    expect(locked.attrs.fill).toBe("red");
    expect(env.ornate.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("does nothing on a view-only canvas", () => {
    const view = makeOrnate(true);
    const r = add(
      view.main,
      new Konva.Rect({ id: "x", type: "RECT", userGenerated: true, fill: "red" })
    );
    expect(applyStyleToNodes(view.ornate, [r], { fill: "blue" })).toBe(0);
    expect(r.attrs.fill).toBe("red");
  });

  it("ignores shapes that are not user-drawn (documents, assets)", () => {
    const doc = rect({ userGenerated: undefined });
    expect(applyStyleToNodes(env.ornate, [doc], { fill: "blue" })).toBe(0);
  });

  it("never styles asset / time series / file tags (e.g. annotation rects)", () => {
    for (const attrs of [
      { coreAssetExternalId: "a-1", fill: "transparent" },
      { coreTimeseriesExternalId: "ts-1" },
      { coreFileExternalId: "f-1" },
    ]) {
      const tag = rect(attrs);
      expect(applyStyleToNodes(env.ornate, [tag], { stroke: "blue" })).toBe(0);
      expect(styleFamilyOfSelection([tag])).toBeNull();
    }
  });

  it("keeps a rule-painted shape's base style in sync", () => {
    const r = rect({ _originalAttrs: { fill: "red", stroke: "black", strokeWidth: 2 } });
    r.setAttr("fill", "orange"); // rule override on screen
    applyStyleToNodes(env.ornate, [r], { fill: "blue" });
    expect((r.attrs._originalAttrs as Record<string, unknown>).fill).toBe("blue");
    expect(env.ornate.updateDefaultStyleAttribute).toHaveBeenCalledWith(r.id(), {
      fill: "blue",
      stroke: "black",
    });
  });

  it("reads the displayed style and detects the selection family", () => {
    const r = rect({ _originalAttrs: { fill: "red", stroke: "black", strokeWidth: 2 } });
    r.setAttr("fill", "orange");
    expect(readNodeStyle(r, "shape")).toEqual({ fill: "red", stroke: "black", strokeWidth: 2 });
    expect(styleFamilyOfSelection([r, rect()])).toBe("shape");
    expect(styleFamilyOfSelection([r, line()])).toBeNull();
    expect(styleFamilyOfSelection([])).toBeNull();
  });
});
