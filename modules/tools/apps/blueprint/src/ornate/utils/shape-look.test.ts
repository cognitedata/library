import Konva from "konva";
import { describe, expect, it } from "vitest";
import { SAVED_ATTRS, applyLook, lookNameOf, removeLook } from "./shape-look";

const outline = {
  name: "outline",
  attrs: { stroke: "#d46ce3", strokeWidth: 3, fill: "transparent" },
};

describe("shape-look", () => {
  it("applies, swaps, and removes looks while preserving original attrs", () => {
    const rect = new Konva.Rect({
      id: "r1",
      x: 10,
      y: 20,
      width: 40,
      height: 30,
      fill: "yellow",
      stroke: "black",
      strokeWidth: 8,
    });

    expect(applyLook(rect, outline)).toBe(true);
    expect(applyLook(rect, outline)).toBe(false);
    expect(lookNameOf(rect)).toBe("outline");
    expect(rect.stroke()).toBe("#d46ce3");
    expect(rect.attrs[SAVED_ATTRS]).toEqual({ stroke: "black", strokeWidth: 8, fill: "yellow" });

    applyLook(rect, { name: "navy", attrs: { stroke: "#1A1A2E", strokeWidth: 3 } });
    expect(lookNameOf(rect)).toBe("navy");
    expect(rect.fill()).toBe("yellow");

    removeLook(rect);
    expect(lookNameOf(rect)).toBeUndefined();
    expect(rect.stroke()).toBe("black");
    expect(rect.strokeWidth()).toBe(8);
  });
});
