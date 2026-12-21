import { describe, expect, it } from "vitest";
import { getShortcutDisplay, matchNudge, matchShortcut } from "./registry";

const key = (init: KeyboardEventInit & { key: string }) => new KeyboardEvent("keydown", init);

describe("shortcut registry", () => {
  it("matches undo/redo, clipboard, selectAll, delete, and recenter per platform", () => {
    expect(matchShortcut(key({ key: "z", metaKey: true }), true)).toBe("undo");
    expect(matchShortcut(key({ key: "z", ctrlKey: true }), false)).toBe("undo");
    expect(matchShortcut(key({ key: "Z", metaKey: true, shiftKey: true }), true)).toBe("redo");
    expect(matchShortcut(key({ key: "y", ctrlKey: true }), false)).toBe("redo");
    expect(matchShortcut(key({ key: "c", metaKey: true }), true)).toBe("copy");
    expect(matchShortcut(key({ key: "v", metaKey: true }), true)).toBe("paste");
    expect(matchShortcut(key({ key: "a", metaKey: true }), true)).toBe("selectAll");
    expect(matchShortcut(key({ key: "Delete" }), true)).toBe("delete");
    expect(
      matchShortcut(
        new KeyboardEvent("keydown", { key: "!", code: "Digit1", shiftKey: true }),
        true
      )
    ).toBe("recenter");
    expect(getShortcutDisplay("undo", true)).toBe("⌘Z");
    expect(getShortcutDisplay("undo", false)).toBe("Ctrl+Z");
  });

  it("matches arrow nudges (1px and 10px with Shift) and ignores plain letters", () => {
    expect(matchNudge(key({ key: "ArrowLeft" }))).toEqual({ dx: -1, dy: 0 });
    expect(matchNudge(key({ key: "ArrowDown", shiftKey: true }))).toEqual({ dx: 0, dy: 10 });
    expect(matchNudge(key({ key: "a" }))).toBeUndefined();
    expect(matchShortcut(key({ key: "v" }), true)).toBeUndefined();
  });
});
