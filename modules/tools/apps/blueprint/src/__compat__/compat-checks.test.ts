import { describe, expect, it } from "vitest";
import { withoutDefaultStrokeWidth } from "./compat-checks";

describe("withoutDefaultStrokeWidth", () => {
  it("drops Konva's default width at any depth and keeps every other width", () => {
    const tree = [
      {
        attrs: { strokeWidth: 2, fill: "red" },
        children: [{ attrs: { strokeWidth: 3 } }, { attrs: { strokeWidth: 0 } }],
      },
    ];
    expect(withoutDefaultStrokeWidth(tree)).toEqual([
      {
        attrs: { fill: "red" },
        children: [{ attrs: { strokeWidth: 3 } }, { attrs: { strokeWidth: 0 } }],
      },
    ]);
  });

  it("treats an explicit 2 and a missing width as the same shape", () => {
    expect(withoutDefaultStrokeWidth([{ attrs: { strokeWidth: 2 } }])).toEqual(
      withoutDefaultStrokeWidth([{ attrs: {} }])
    );
  });
});
