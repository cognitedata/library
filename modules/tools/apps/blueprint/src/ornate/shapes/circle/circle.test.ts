import Konva from "konva";
import { describe, expect, it } from "vitest";

import { Circle } from "./circle";

describe("ornate Circle shape", () => {
  it("creates a Konva.Circle with CIRCLE type", () => {
    const circle = new Circle({ id: "c1", x: 0, y: 0, radius: 12 });
    expect(circle.shape).toBeInstanceOf(Konva.Circle);
    expect(circle.shape.attrs.type).toBe("CIRCLE");
  });
});
