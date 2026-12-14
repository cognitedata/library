import { describe, expect, it } from "vitest";

import { calculateBadgePositions, shouldShowIcon } from "./RelationIconBadge";

describe("RelationIconBadge helpers", () => {
  it("distributes badge positions along the shape top edge", () => {
    const positions = calculateBadgePositions({ x: 100, y: 200 }, 80, 40, 2);
    expect(positions).toHaveLength(2);
    expect(positions[0].x).toBeLessThan(positions[1].x);
    expect(positions[0].shapeWidth).toBe(80);
  });

  it("hides icons when zoom is below the threshold", () => {
    expect(shouldShowIcon(0.25)).toBe(false);
    expect(shouldShowIcon(0.6)).toBe(true);
    expect(shouldShowIcon(0.4, 0.4)).toBe(true);
  });
});
