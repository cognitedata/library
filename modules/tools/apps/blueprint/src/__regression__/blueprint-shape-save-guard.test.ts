/**
 * REGRESSION: partial canvas export must not overwrite a large blueprint in DMS.
 *
 * HAR 2026-07-23: Test 2 Blueprint had 780 shapes in DMS; autosave wrote 319 because the
 * guard compared top-level ornate array length instead of flat shape count.
 *
 * LOCK: isIncompleteShapeSave + maxFlatShapeBaseline — do not weaken the 0.95 ratio without
 * updating this test.
 */

import type { OrnateShapeObject } from "@/ornate/ornate";
import { describe, expect, it } from "vitest";
import {
  countFlatOrnateShapes,
  isIncompleteShapeSave,
  maxFlatShapeBaseline,
} from "../Blueprint/utils/blueprint-load-utils";

describe("blueprint shape save guard", () => {
  it("flags export far below DMS baseline (780 vs 319)", () => {
    expect(isIncompleteShapeSave(319, 780)).toBe(true);
  });

  it("allows export within 95% of baseline", () => {
    expect(isIncompleteShapeSave(750, 780)).toBe(false);
    expect(isIncompleteShapeSave(741, 780)).toBe(false);
  });

  it("ignores small blueprints", () => {
    expect(isIncompleteShapeSave(10, 40)).toBe(false);
  });

  it("maxFlatShapeBaseline picks the highest count", () => {
    expect(maxFlatShapeBaseline(319, 780, undefined)).toBe(780);
    expect(maxFlatShapeBaseline(undefined, undefined)).toBeUndefined();
  });

  it("countFlatOrnateShapes includes nested children", () => {
    const shapes: OrnateShapeObject[] = [
      {
        className: "Group",
        attrs: { id: "root", type: "GROUP" },
        children: [
          { className: "Rect", attrs: { id: "child-1", type: "RECT" }, children: [] },
          { className: "Rect", attrs: { id: "child-2", type: "RECT" }, children: [] },
        ],
      },
    ];
    expect(countFlatOrnateShapes(shapes)).toBe(3);
  });
});
