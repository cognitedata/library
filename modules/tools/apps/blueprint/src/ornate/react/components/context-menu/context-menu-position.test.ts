import { describe, expect, it } from "vitest";
import { CONTEXT_MENU_GAP, contextMenuPosition } from "./context-menu-position";

describe("contextMenuPosition", () => {
  const box = { x: 200, y: 300, width: 120, height: 80 };

  it("sits above the selection, never touching it", () => {
    const pos = contextMenuPosition(box, 40);
    expect(pos.placement).toBe("above");
    expect(pos.y + 40 + CONTEXT_MENU_GAP).toBeLessThanOrEqual(box.y);
    expect(pos.x).toBe(box.x);
  });

  it("flips below when there is no room above", () => {
    const pos = contextMenuPosition({ ...box, y: 10 }, 40);
    expect(pos.placement).toBe("below");
    expect(pos.y).toBeGreaterThanOrEqual(10 + box.height);
  });

  it("uses the measured height to decide", () => {
    expect(contextMenuPosition({ ...box, y: 50 }, 40).placement).toBe("above");
    expect(contextMenuPosition({ ...box, y: 50 }, 60).placement).toBe("below");
  });
});
