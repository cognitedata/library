import {
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_HOVER_FILL,
  TIME_SERIES_HOVER_FILL,
} from "@/Blueprint/utils/annotation-targets";
import Konva from "konva";
import { describe, expect, it } from "vitest";
import { HISTORY_IGNORED_ATTRS } from "./history/snapshot-diff";
import { stripRuntimeAttrs } from "./ornate";
import { SELECTION_RUNTIME_ATTRS } from "./runtime-attrs";
import { setTextFramePaint, textSelectionWash } from "./shapes/text/text-frame";

type TestNode = {
  className: string;
  attrs: Record<string, unknown>;
  children?: TestNode[];
};

const node = (attrs: Record<string, unknown>, children?: TestNode[]): TestNode => ({
  className: "Rect",
  attrs: { id: "a", type: "RECT", ...attrs },
  ...(children ? { children } : {}),
});

describe("runtime attrs of the selection and hover wash", () => {
  it("history ignores every one of them", () => {
    for (const attr of SELECTION_RUNTIME_ATTRS) expect(HISTORY_IGNORED_ATTRS.has(attr)).toBe(true);
  });

  it("strips them, and a washed fill, from a tree without touching the input", () => {
    const child = node({ id: "c", fill: TIME_SERIES_HOVER_FILL, _diagramAnnotationSelected: true });
    const tree = Object.freeze(
      node(
        {
          fill: ANNOTATION_HOVER_FILL,
          _diagramAnnotationHoverRestoreFill: "red",
          _selectionWash: ANNOTATION_HOVER_FILL,
          visible: false,
          stroke: "black",
        },
        [child]
      )
    );
    const out = stripRuntimeAttrs(tree);
    expect(out.attrs).toEqual({ id: "a", type: "RECT", fill: "red", stroke: "black" });
    expect(out.children?.[0].attrs).toEqual({
      id: "c",
      type: "RECT",
      fill: ANNOTATION_DEFAULT_FILL,
    });
    expect(tree.attrs.fill).toBe(ANNOTATION_HOVER_FILL);
    expect(child.attrs.fill).toBe(TIME_SERIES_HOVER_FILL);
  });

  it("returns the same reference when there is nothing to strip", () => {
    const tree = node({ fill: "red" }, [node({ id: "c", fill: "blue" })]);
    expect(stripRuntimeAttrs(tree)).toBe(tree);
    expect(stripRuntimeAttrs(undefined)).toBeUndefined();
  });

  it("cleans a stored wash off a linked shape but keeps a plain drawing's matching fill", () => {
    const linked = node({ fill: ANNOTATION_HOVER_FILL, coreAssetExternalId: "pump-1" });
    expect(stripRuntimeAttrs(linked).attrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
    const plain = node({ fill: ANNOTATION_HOVER_FILL });
    expect(stripRuntimeAttrs(plain)).toBe(plain);
  });

  it("leaves a text fill alone: it is the glyph colour, never a wash", () => {
    const text = {
      className: "Text",
      attrs: { id: "t", type: "TEXT", fill: ANNOTATION_HOVER_FILL },
    };
    expect(stripRuntimeAttrs(text)).toBe(text);
  });
});

describe("textSelectionWash", () => {
  it("is the wash attr, unless a rule paints the box with a colour", () => {
    const text = new Konva.Text({ _selectionWash: ANNOTATION_HOVER_FILL });
    expect(textSelectionWash(text)).toBe(ANNOTATION_HOVER_FILL);
    setTextFramePaint(text, { stroke: "red" });
    expect(textSelectionWash(text)).toBe(ANNOTATION_HOVER_FILL);
    setTextFramePaint(text, { fill: "transparent" });
    expect(textSelectionWash(text)).toBe(ANNOTATION_HOVER_FILL);
    setTextFramePaint(text, { fill: "rgba(204, 0, 0, 0.25)" });
    expect(textSelectionWash(text)).toBeUndefined();
    setTextFramePaint(text);
    expect(textSelectionWash(text)).toBe(ANNOTATION_HOVER_FILL);
    expect(textSelectionWash(new Konva.Text())).toBeUndefined();
  });
});
