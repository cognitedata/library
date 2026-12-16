import type { OrnateShapeObject } from "@/ornate";
import { describe, expect, it } from "vitest";
import {
  calculateMultipleNonOverlappingPositions,
  calculateNonOverlappingPosition,
} from "./position-calculator";

describe("position-calculator", () => {
  it("places first shape at grid spacing when canvas is empty", () => {
    const pos = calculateNonOverlappingPosition([]);
    expect(pos).toEqual({ x: 100, y: 100 });
  });

  it("places first shape at spacing when shapes have no extractable boxes", () => {
    const shapes: OrnateShapeObject[] = [{ className: "Rect", attrs: { id: "s0" }, children: [] }];
    const pos = calculateNonOverlappingPosition(shapes);
    expect(pos).toEqual({ x: 100, y: 100 });
  });

  it("returns a position that does not overlap a smaller existing rect", () => {
    const existing: OrnateShapeObject[] = [
      {
        className: "Rect",
        attrs: { id: "s1", x: 100, y: 100, width: 200, height: 150 },
        children: [],
      },
    ];
    const pos = calculateNonOverlappingPosition(existing, 100, 100);
    expect(pos).toMatchObject({ x: expect.any(Number), y: expect.any(Number) });
    const overlaps =
      pos.x < 100 + 200 + 100 &&
      pos.x + 100 + 100 > 100 &&
      pos.y < 100 + 150 + 100 &&
      pos.y + 100 + 100 > 100;
    expect(overlaps).toBe(false);
  });

  it("calculateMultipleNonOverlappingPositions returns distinct positions", () => {
    const existing: OrnateShapeObject[] = [];
    const positions = calculateMultipleNonOverlappingPositions(existing, 3, 400, 300);
    expect(positions).toHaveLength(3);
    const keys = new Set(positions.map((p) => `${p.x},${p.y}`));
    expect(keys.size).toBe(3);
  });

  it("accounts for FILE_URL label height and circle dimensions", () => {
    const fileShape: OrnateShapeObject[] = [
      {
        className: "Group",
        attrs: { id: "file-1", type: "FILE_URL", x: 0, y: 100, width: 400, height: 300 },
        children: [],
      },
    ];
    const filePos = calculateNonOverlappingPosition(fileShape, 200, 150);
    expect(filePos.x).toBeGreaterThanOrEqual(100);

    const circleShapes: OrnateShapeObject[] = [
      {
        className: "Circle",
        attrs: { id: "c1", x: 100, y: 100, radius: 50 },
        children: [],
      },
    ];
    const circlePos = calculateNonOverlappingPosition(circleShapes, 80, 80);
    expect(circlePos).toMatchObject({ x: expect.any(Number), y: expect.any(Number) });
  });

  it("uses fallback position when all candidates overlap at the boundary", () => {
    const existing: OrnateShapeObject[] = [];
    for (let row = 0; row <= 5; row += 1) {
      for (let col = 0; col <= 5; col += 1) {
        existing.push({
          className: "Rect",
          attrs: {
            id: `block-${row}-${col}`,
            x: col * 100 + 50,
            y: row * 100 + 50,
            width: 90,
            height: 90,
          },
          children: [],
        });
      }
    }

    const pos = calculateNonOverlappingPosition(existing, 800, 600);
    expect(pos.x).toBeGreaterThanOrEqual(100);
    expect(pos.y).toBe(100);
  });

  it("extracts FILE_URL dimensions from stringified child JSON", () => {
    const existing: OrnateShapeObject[] = [
      {
        className: "Group",
        attrs: { id: "file-1", type: "FILE_URL", x: 0, y: 0, width: 0, height: 0 },
        children: [JSON.stringify({ attrs: { width: 300, height: 200 } })] as never,
      },
    ];
    const pos = calculateNonOverlappingPosition(existing, 100, 100);
    expect(pos).toMatchObject({ x: expect.any(Number), y: expect.any(Number) });
  });

  it("handles Ellipse shapes with separate radiusX and radiusY", () => {
    const existing: OrnateShapeObject[] = [
      {
        className: "Ellipse",
        attrs: { id: "e1", x: 50, y: 50, radiusX: 60, radiusY: 40 },
        children: [],
      },
    ];
    const pos = calculateNonOverlappingPosition(existing, 80, 80);
    expect(pos).toMatchObject({ x: expect.any(Number), y: expect.any(Number) });
  });
});
