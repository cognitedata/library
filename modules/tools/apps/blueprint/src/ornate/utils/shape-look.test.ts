import Konva from "konva";
import { describe, expect, it } from "vitest";

import { SAVED_ATTRS, applyLook, attrsWithoutLook, lookNameOf, removeLook } from "./shape-look";

const outline = {
  name: "outline",
  attrs: { stroke: "#d46ce3", strokeWidth: 3, fill: "transparent", dash: undefined },
};

const userRect = () =>
  new Konva.Rect({
    id: "r1",
    x: 10,
    y: 20,
    width: 40,
    height: 30,
    fill: "yellow",
    stroke: "black",
    strokeWidth: 8,
    dash: [4, 2],
  });

describe("applyLook", () => {
  it("shows the look and keeps the saved values for the save", () => {
    const rect = userRect();
    expect(applyLook(rect, outline)).toBe(true);

    expect(lookNameOf(rect)).toBe("outline");
    expect(rect.stroke()).toBe("#d46ce3");
    expect(rect.strokeWidth()).toBe(3);
    expect(rect.fill()).toBe("transparent");
    expect(rect.attrs.dash).toBeUndefined();
    expect(rect.attrs[SAVED_ATTRS]).toEqual({
      stroke: "black",
      strokeWidth: 8,
      fill: "yellow",
      dash: [4, 2],
    });
  });

  it("is a no-op when the node already wears the look", () => {
    const rect = userRect();
    applyLook(rect, outline);
    expect(applyLook(rect, outline)).toBe(false);
    expect(rect.attrs[SAVED_ATTRS]).toMatchObject({ stroke: "black" });
  });

  it("swaps one look for another without losing the saved values", () => {
    const rect = userRect();
    applyLook(rect, outline);
    applyLook(rect, { name: "navy", attrs: { stroke: "#1A1A2E", strokeWidth: 3 } });
    expect(lookNameOf(rect)).toBe("navy");
    expect(rect.stroke()).toBe("#1A1A2E");
    expect(rect.fill()).toBe("yellow");
    expect(rect.attrs[SAVED_ATTRS]).toEqual({ stroke: "black", strokeWidth: 8 });
  });

  it("saves the rule-paint base instead of the paint, and makes the look the new base", () => {
    const rect = userRect();
    rect.attrs._originalAttrs = { fill: "yellow", stroke: "black", strokeWidth: 8, opacity: 1 };
    rect.fill("rgba(255, 0, 0, 0.25)");

    applyLook(rect, outline);

    expect(rect.attrs[SAVED_ATTRS]).toMatchObject({ fill: "yellow", stroke: "black" });
    expect(rect.attrs._originalAttrs).toEqual({
      fill: "transparent",
      stroke: "#d46ce3",
      strokeWidth: 3,
      opacity: 1,
    });
  });
});

describe("removeLook", () => {
  it("restores the saved style exactly and forgets rule paint made on the look", () => {
    const rect = userRect();
    const before = { ...rect.attrs };
    applyLook(rect, outline);
    rect.attrs._originalAttrs = { fill: "transparent", stroke: "#d46ce3" };
    rect.fill("red");

    expect(removeLook(rect)).toBe(true);

    expect(rect.attrs).toEqual(before);
    expect(lookNameOf(rect)).toBeUndefined();
  });

  it("drops attrs the shape did not have before the look", () => {
    const rect = new Konva.Rect({ id: "plain", width: 10, height: 10 });
    applyLook(rect, outline);
    removeLook(rect);
    expect("stroke" in rect.attrs).toBe(false);
    expect("fill" in rect.attrs).toBe(false);
  });

  it("returns false for a node without a look", () => {
    expect(removeLook(userRect())).toBe(false);
  });
});

describe("attrsWithoutLook", () => {
  it("returns the attrs unchanged (same object) for a node without a look", () => {
    const attrs = { id: "a", fill: "red", _diagramAnnotationHoverBound: true };
    expect(attrsWithoutLook(attrs)).toBe(attrs);
  });

  it("writes the saved values and leaves out runtime attrs", () => {
    const rect = userRect();
    applyLook(rect, outline);
    rect.attrs._originalAttrs = { fill: "transparent" };
    rect.fill("red");

    const saved = attrsWithoutLook(rect.toObject().attrs);

    expect(saved).toEqual({
      id: "r1",
      x: 10,
      y: 20,
      width: 40,
      height: 30,
      fill: "yellow",
      stroke: "black",
      strokeWidth: 8,
      dash: [4, 2],
    });
  });

  it("copies saved arrays so a save never shares them with the live node", () => {
    const rect = userRect();
    applyLook(rect, outline);
    const saved = attrsWithoutLook(rect.attrs);
    expect(saved.dash).toEqual([4, 2]);
    expect(saved.dash).not.toBe((rect.attrs[SAVED_ATTRS] as { dash: number[] }).dash);
  });
});
