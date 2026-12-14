import { describe, expect, it } from "vitest";

import { REPAIRED_SHAPE_SIZE, isBrokenShapeSize, withRepairedShapeSize } from "./size-repair";

describe("withRepairedShapeSize", () => {
  it("gives a rectangle with a zero, NaN or infinite size the minimum size back", () => {
    for (const broken of [0, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(withRepairedShapeSize({ id: "r", type: "RECT", width: 328, height: broken })).toEqual({
        id: "r",
        type: "RECT",
        width: 328,
        height: REPAIRED_SHAPE_SIZE,
      });
    }
  });

  it("lets a text or an image size itself again", () => {
    expect(withRepairedShapeSize({ id: "t", type: "TEXT", text: "Hi", width: 0 })).toEqual({
      id: "t",
      type: "TEXT",
      text: "Hi",
    });
    expect(withRepairedShapeSize({ id: "i", type: "IMAGE", width: Number.NaN, height: 0 })).toEqual(
      { id: "i", type: "IMAGE" }
    );
  });

  it("returns valid shapes and other shape types as the very same object", () => {
    const shapes = [
      { id: "ok", type: "RECT", width: 328, height: 8 },
      { id: "flipped", type: "RECT", width: -40, height: 10 },
      { id: "tiny", type: "RECT", width: 0.25, height: 0.25 },
      { id: "doc", type: "FILE_URL", width: 0, height: 0 },
      { id: "line", type: "LINE", width: 0 },
      { id: "auto", type: "TEXT", width: "auto" },
      { id: "untyped", width: 0 },
    ];
    for (const attrs of shapes) expect(withRepairedShapeSize(attrs)).toBe(attrs);
  });

  it("never changes the input (saved state can be frozen)", () => {
    const attrs = Object.freeze({ id: "r", type: "RECT", width: 0, height: 0 });
    expect(() => withRepairedShapeSize(attrs)).not.toThrow();
    expect(attrs.width).toBe(0);
  });

  it("only counts a number as broken", () => {
    expect(isBrokenShapeSize("RECT", "0")).toBe(false);
    expect(isBrokenShapeSize("RECT", undefined)).toBe(false);
    expect(isBrokenShapeSize(undefined, 0)).toBe(false);
  });
});
