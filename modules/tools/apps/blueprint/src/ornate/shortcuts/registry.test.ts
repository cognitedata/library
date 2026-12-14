import { afterEach, describe, expect, it } from "vitest";

import {
  getNativeSelectSurface,
  getNativeSelectionSurface,
  getShortcutDisplay,
  isTypingTarget,
  matchNudge,
  matchShortcut,
  withShortcut,
} from "./registry";

const key = (init: KeyboardEventInit & { key: string }) => new KeyboardEvent("keydown", init);

describe("shortcut registry", () => {
  it("matches undo / redo with the platform modifier", () => {
    expect(matchShortcut(key({ key: "z", metaKey: true }), true)).toBe("undo");
    expect(matchShortcut(key({ key: "z", ctrlKey: true }), false)).toBe("undo");
    expect(matchShortcut(key({ key: "Z", metaKey: true, shiftKey: true }), true)).toBe("redo");
    // Ctrl is not the modifier on Mac, and Cmd is not on Windows.
    expect(matchShortcut(key({ key: "z", ctrlKey: true }), true)).toBeUndefined();
    expect(matchShortcut(key({ key: "z", metaKey: true }), false)).toBeUndefined();
  });

  it("Ctrl+Y redoes on Windows only", () => {
    expect(matchShortcut(key({ key: "y", ctrlKey: true }), false)).toBe("redo");
    expect(matchShortcut(key({ key: "y", ctrlKey: true }), true)).toBeUndefined();
  });

  it("matches arrange by physical bracket key so layouts do not matter", () => {
    const ev = (code: string, shiftKey = false) =>
      new KeyboardEvent("keydown", { key: "}", code, metaKey: true, shiftKey });
    expect(matchShortcut(ev("BracketRight"), true)).toBe("forward");
    expect(matchShortcut(ev("BracketLeft"), true)).toBe("backward");
    expect(matchShortcut(ev("BracketRight", true), true)).toBe("front");
    expect(matchShortcut(ev("BracketLeft", true), true)).toBe("back");
  });

  it("matches clipboard, select-all and delete", () => {
    expect(matchShortcut(key({ key: "c", metaKey: true }), true)).toBe("copy");
    expect(matchShortcut(key({ key: "x", metaKey: true }), true)).toBe("cut");
    expect(matchShortcut(key({ key: "v", metaKey: true }), true)).toBe("paste");
    expect(matchShortcut(key({ key: "a", metaKey: true }), true)).toBe("selectAll");
    expect(matchShortcut(key({ key: "Delete" }), true)).toBe("delete");
    expect(matchShortcut(key({ key: "Backspace" }), true)).toBe("delete");
  });

  it("matches recenter as Shift+1 by physical key, on every layout", () => {
    const ev = (init: KeyboardEventInit) =>
      new KeyboardEvent("keydown", { key: "!", code: "Digit1", ...init });
    expect(matchShortcut(ev({ shiftKey: true }), true)).toBe("recenter");
    expect(matchShortcut(ev({ key: "+", shiftKey: true }), false)).toBe("recenter");
    expect(matchShortcut(ev({ key: "1" }), true)).toBeUndefined();
    expect(matchShortcut(ev({ shiftKey: true, metaKey: true }), true)).toBeUndefined();
    expect(getShortcutDisplay("recenter", true)).toBe("⇧1");
    expect(getShortcutDisplay("recenter", false)).toBe("Shift+1");
  });

  it("plain letters are not shortcuts (tools are chosen from the dock)", () => {
    for (const k of "vhrcplt".split("")) {
      expect(matchShortcut(key({ key: k }), true)).toBeUndefined();
    }
  });

  it("ignores unbound modifier chords and Alt chords", () => {
    expect(matchShortcut(key({ key: "r", ctrlKey: true }), false)).toBeUndefined();
    expect(matchShortcut(key({ key: "z", metaKey: true, altKey: true }), true)).toBeUndefined();
  });

  it("nudge: arrows are 1px, Shift is 10px, modifiers are ignored", () => {
    expect(matchNudge(key({ key: "ArrowLeft" }))).toEqual({ dx: -1, dy: 0 });
    expect(matchNudge(key({ key: "ArrowDown", shiftKey: true }))).toEqual({ dx: 0, dy: 10 });
    expect(matchNudge(key({ key: "ArrowUp", metaKey: true }))).toBeUndefined();
    expect(matchNudge(key({ key: "a" }))).toBeUndefined();
  });

  it("formats the same shortcut per platform", () => {
    expect(getShortcutDisplay("undo", true)).toBe("⌘Z");
    expect(getShortcutDisplay("undo", false)).toBe("Ctrl+Z");
    expect(getShortcutDisplay("redo", true)).toBe("⌘⇧Z");
    expect(getShortcutDisplay("redo", false)).toBe("Ctrl+Shift+Z");
    expect(withShortcut("Undo move", "undo", true)).toBe("Undo move (⌘Z)");
    expect(withShortcut("Delete", "delete", false)).toBe("Delete (Del)");
    expect(withShortcut("Show/hide", undefined)).toBe("Show/hide");
  });

  it("recognises typing targets", () => {
    const input = document.createElement("input");
    const area = document.createElement("textarea");
    const editable = document.createElement("div");
    editable.setAttribute("contenteditable", "true");
    const inner = document.createElement("span");
    editable.appendChild(inner);
    document.body.append(input, area, editable);
    expect(isTypingTarget(input)).toBe(true);
    expect(isTypingTarget(area)).toBe(true);
    expect(isTypingTarget(inner)).toBe(true);
    expect(isTypingTarget(document.createElement("div"))).toBe(false);
    expect(isTypingTarget(null)).toBe(false);
    document.body.innerHTML = "";
  });

  describe("native-select surfaces (card text)", () => {
    const build = () => {
      const card = document.createElement("div");
      card.setAttribute("data-native-select", "");
      const text = document.createElement("span");
      text.textContent = "hello";
      card.appendChild(text);
      const outside = document.createElement("p");
      outside.textContent = "outside";
      document.body.append(card, outside);
      return { card, text, outside };
    };

    afterEach(() => {
      window.getSelection()?.removeAllRanges();
      document.body.innerHTML = "";
    });

    it("finds the card around an element or a text node, and nothing elsewhere", () => {
      const { card, text, outside } = build();
      expect(getNativeSelectSurface(card)).toBe(card);
      expect(getNativeSelectSurface(text)).toBe(card);
      expect(getNativeSelectSurface(text.firstChild)).toBe(card);
      expect(getNativeSelectSurface(outside)).toBeNull();
      expect(getNativeSelectSurface(null)).toBeNull();
      expect(getNativeSelectSurface(window)).toBeNull();
    });

    it("reports the card holding selected text, not a bare caret or outside text", () => {
      const { card, text, outside } = build();
      const selection = window.getSelection();
      expect(getNativeSelectionSurface()).toBeNull();

      selection?.collapse(text.firstChild, 2);
      expect(getNativeSelectionSurface()).toBeNull();

      selection?.selectAllChildren(text);
      expect(getNativeSelectionSurface()).toBe(card);

      selection?.selectAllChildren(outside);
      expect(getNativeSelectionSurface()).toBeNull();
    });
  });
});
