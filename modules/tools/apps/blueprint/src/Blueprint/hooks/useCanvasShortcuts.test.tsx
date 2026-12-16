import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { render, renderHook } from "@testing-library/react";
import { type Mock, afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { clearClipboard, hasClipboardContent } from "@/ornate/actions/clipboard";
import { LOCKED_ATTEMPT_EVENT } from "@/ornate/lock/frozen";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect, Text } from "@/ornate/shapes";
import { isMacPlatform } from "@/ornate/shortcuts/registry";
import {
  type BlockingSurfaceKind,
  openBlockingSurface,
  resetBlockingSurfacesForTests,
} from "@/utils/blocking-surfaces";

import { getShortcutBlocker, useCanvasShortcuts } from "./useCanvasShortcuts";

function press(
  init: KeyboardEventInit & { key: string },
  target: EventTarget = document.body
): KeyboardEvent {
  const e = new KeyboardEvent("keydown", { bubbles: true, cancelable: true, ...init });
  target.dispatchEvent(e);
  return e;
}

/** A key with the platform's primary modifier (Cmd on Mac, Ctrl elsewhere). */
const mod = (key: string, extra: KeyboardEventInit = {}, target: EventTarget = document.body) =>
  press({ key, ...(isMacPlatform() ? { metaKey: true } : { ctrlKey: true }), ...extra }, target);

describe("useCanvasShortcuts", () => {
  let ornate: CogniteOrnate;
  const deleteShapes = vi.fn();

  const mount = (overrides: { canDelete?: boolean } = {}) =>
    renderHook(() =>
      useCanvasShortcuts({
        ornateViewerRef: { current: ornate },
        isReady: true,
        canDelete: overrides.canDelete ?? true,
        deleteShapes,
      })
    );

  const addAndSelect = (...ids: string[]) => {
    ornate.addShape(ids.map((id) => new Rect({ id, x: 0, y: 0, width: 50, height: 50 })));
    ornate.history.rebase();
    ornate.transformer.setSelectedNodes(ids.map((id) => ornate.getNodeById(id)) as never);
  };

  beforeEach(() => {
    vi.clearAllMocks();
    clearClipboard();
    mountOrnateContainer("shortcuts-host");
    ornate = new CogniteOrnate({ container: "#shortcuts-host" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("undo and redo through the keyboard", () => {
    mount();
    ornate.addShape([new Rect({ id: "a", x: 0, y: 0, width: 10, height: 10 })]);
    ornate.emitSaveEvent({ history: "Draw" });
    expect(mod("z").defaultPrevented).toBe(true);
    expect(ornate.getNodeById("a", { silent: true })).toBeUndefined();
    expect(ornate.history.canRedo).toBe(true);
    expect(mod("z", { shiftKey: true }).defaultPrevented).toBe(true);
    expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
  });

  it("undo reaches the blueprint from a just-clicked switch, other keys stay with it", () => {
    mount();
    addAndSelect("a");
    const toggle = document.createElement("input");
    toggle.type = "checkbox";
    toggle.setAttribute("role", "switch");
    document.body.appendChild(toggle);
    ornate.getNodeById("a")?.setAttr("hideUnit", true);
    ornate.emitSaveEvent({ history: "Hide unit" });

    expect(mod("z", {}, toggle).defaultPrevented).toBe(true);
    expect(ornate.getNodeById("a")?.getAttr("hideUnit")).toBeUndefined();

    press({ key: "Backspace" }, toggle);
    expect(deleteShapes).not.toHaveBeenCalled();

    const text = document.createElement("input");
    document.body.appendChild(text);
    expect(mod("z", { shiftKey: true }, text).defaultPrevented).toBe(false);
  });

  it("Cmd/Ctrl+A selects the canvas shapes and never the page, even from the sidebar", () => {
    mount();
    ornate.addShape([
      new Rect({ id: "a", type: "RECT", x: 0, y: 0, width: 10, height: 10 }),
      new Rect({ id: "b", type: "RECT", x: 20, y: 0, width: 10, height: 10 }),
    ]);
    const sidebarButton = document.createElement("button");
    document.body.appendChild(sidebarButton);

    expect(mod("a", {}, sidebarButton).defaultPrevented).toBe(true);
    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a", "b"]);
  });

  it("Cmd/Ctrl+A on an empty canvas still keeps the browser from selecting the page", () => {
    mount();
    expect(mod("a").defaultPrevented).toBe(true);
  });

  it("leaves Cmd/Ctrl+A alone inside a text field", () => {
    mount();
    const input = document.createElement("input");
    document.body.appendChild(input);
    expect(mod("a", {}, input).defaultPrevented).toBe(false);

    const dialog = document.createElement("div");
    dialog.setAttribute("role", "dialog");
    const dialogText = document.createElement("p");
    dialog.append(dialogText);
    document.body.append(dialog);
    expect(mod("a", {}, dialogText).defaultPrevented).toBe(false);
  });

  it("does not swallow undo when there is nothing to undo", () => {
    mount();
    expect(mod("z").defaultPrevented).toBe(false);
  });

  it("Shift+1 recenters the canvas, also in view-only mode, but not while typing", () => {
    mount();
    const fit = vi.spyOn(ornate, "zoomToFitContent");
    const shift1 = (target?: EventTarget) =>
      press({ key: "!", code: "Digit1", shiftKey: true }, target);

    expect(shift1().defaultPrevented).toBe(true);
    expect(fit).toHaveBeenCalledTimes(1);

    ornate.readOnly = true;
    shift1();
    expect(fit).toHaveBeenCalledTimes(2);

    const input = document.createElement("input");
    document.body.appendChild(input);
    expect(shift1(input).defaultPrevented).toBe(false);
    expect(fit).toHaveBeenCalledTimes(2);
  });

  it("Delete removes the selection through the single delete path", () => {
    mount();
    addAndSelect("a");
    const e = press({ key: "Delete" });
    expect(e.defaultPrevented).toBe(true);
    expect(deleteShapes).toHaveBeenCalledTimes(1);
    expect(deleteShapes.mock.calls[0][0].map((n: { id: () => string }) => n.id())).toEqual(["a"]);
  });

  it("Delete does nothing without permission or in view-only mode", () => {
    mount({ canDelete: false });
    addAndSelect("a");
    press({ key: "Delete" });
    expect(deleteShapes).not.toHaveBeenCalled();
  });

  it("is ignored in view-only mode", () => {
    mount();
    addAndSelect("a");
    ornate.readOnly = true;
    press({ key: "Backspace" });
    press({ key: "ArrowRight" });
    expect(deleteShapes).not.toHaveBeenCalled();
    expect(ornate.getNodeById("a")?.x()).toBe(0);
  });

  it("is ignored while typing in inputs and the text-tool textarea", () => {
    mount();
    addAndSelect("a");
    const input = document.createElement("input");
    const area = document.createElement("textarea");
    document.body.append(input, area);
    for (const el of [input, area]) {
      el.focus();
      expect(press({ key: "Delete" }, el).defaultPrevented).toBe(false);
      expect(mod("a", {}, el).defaultPrevented).toBe(false);
      expect(press({ key: "r" }, el).defaultPrevented).toBe(false);
    }
    expect(deleteShapes).not.toHaveBeenCalled();
  });

  it("is ignored from inside an open dialog or menu", () => {
    mount();
    addAndSelect("a");
    const dialog = document.createElement("div");
    dialog.setAttribute("role", "dialog");
    dialog.setAttribute("aria-modal", "true");
    const button = document.createElement("button");
    dialog.append(button);
    document.body.append(dialog);
    button.focus();
    expect(press({ key: "Delete" }, button).defaultPrevented).toBe(false);
    expect(deleteShapes).not.toHaveBeenCalled();
  });

  it.each<BlockingSurfaceKind>(["modal", "drawer", "confirm", "overlay"])(
    "is off while a %s is open, and back on once it closes",
    (kind) => {
      mount();
      addAndSelect("a", "b");
      const close = openBlockingSurface(kind);
      try {
        press({ key: "Backspace" });
        expect(mod("a").defaultPrevented).toBe(false);
        press({ key: "ArrowRight" });
        expect(deleteShapes).not.toHaveBeenCalled();
        expect(ornate.getNodeById("a")?.x()).toBe(0);
        press({ key: "Escape" });
        expect(ornate.transformer.nodes()).toHaveLength(2);
      } finally {
        close();
        resetBlockingSurfacesForTests();
      }
      press({ key: "Backspace" });
      expect(deleteShapes).toHaveBeenCalledTimes(1);
    }
  );

  it("still takes keys that come from the canvas while a surface is open", () => {
    mount();
    addAndSelect("a");
    const close = openBlockingSurface("drawer");
    try {
      press({ key: "Backspace" }, ornate.stage.container());
      expect(deleteShapes).toHaveBeenCalledTimes(1);
    } finally {
      close();
    }
  });

  it("is NOT blocked by closed drawers that stay mounted with aria-modal (Fusion regression)", () => {
    mount();
    addAndSelect("a");
    for (let i = 0; i < 4; i++) {
      const root = document.createElement("div");
      root.className = "MuiDrawer-root MuiDrawer-hidden";
      root.setAttribute("aria-hidden", "true");
      const content = document.createElement("div");
      content.setAttribute("role", "dialog");
      content.setAttribute("aria-modal", "true");
      root.append(content);
      document.body.append(root);
    }
    expect(press({ key: "Delete" }).defaultPrevented).toBe(true);
    expect(deleteShapes).toHaveBeenCalledTimes(1);
    ornate.addShape([new Rect({ id: "u", x: 0, y: 0, width: 5, height: 5 })]);
    ornate.emitSaveEvent({ history: "Draw" });
    expect(mod("z").defaultPrevented).toBe(true);
  });

  describe("getShortcutBlocker", () => {
    const evt = (target: EventTarget | null, defaultPrevented = false) => ({
      target,
      defaultPrevented,
    });

    it("explains why a key is ignored", () => {
      const input = document.createElement("input");
      input.id = "search";
      expect(getShortcutBlocker(evt(input), ornate)).toBe("typing target: input#search");
      expect(getShortcutBlocker(evt(document.body, true), ornate)).toBe("already handled");
      expect(getShortcutBlocker(evt(document.body), undefined)).toBe("canvas not ready");
    });

    it("is null for a plain canvas key", () => {
      expect(getShortcutBlocker(evt(document.body), ornate)).toBeNull();
    });

    it("reports a drawing in progress", () => {
      ornate.activeTool = { name: "RECT", isDrawing: true } as never;
      expect(getShortcutBlocker(evt(document.body), ornate)).toBe("gesture in progress: drawing");
    });
  });

  it("logs why a key was ignored when the debug switch is on", () => {
    mount();
    localStorage.setItem("blueprint.debugShortcuts", "1");
    const info = vi.spyOn(console, "info").mockImplementation(() => {});
    const input = document.createElement("input");
    document.body.append(input);
    press({ key: "Delete" }, input);
    expect(info).toHaveBeenCalledWith(expect.stringContaining("ignored (typing target: input"));
    localStorage.removeItem("blueprint.debugShortcuts");
    info.mockClear();
    press({ key: "Delete" }, input);
    expect(info).not.toHaveBeenCalled();
    info.mockRestore();
  });

  it("only prevents default for keys it handles", () => {
    mount();
    expect(press({ key: "q" }).defaultPrevented).toBe(false);
    // Delete with nothing selected falls through.
    expect(press({ key: "ArrowLeft" }).defaultPrevented).toBe(false);
  });

  it("plain letters do nothing (tools are chosen from the dock)", () => {
    mount();
    for (const key of "vhrcplt") expect(press({ key }).defaultPrevented).toBe(false);
  });

  it("arrow keys nudge by 1px, Shift by 10px", () => {
    mount();
    addAndSelect("a");
    press({ key: "ArrowRight" });
    expect(ornate.getNodeById("a")?.x()).toBe(1);
    press({ key: "ArrowDown", shiftKey: true });
    expect(ornate.getNodeById("a")?.y()).toBe(10);
  });

  it("Esc deselects, but cancels a drawing first", () => {
    mount();
    addAndSelect("a");
    const cancelDrawing = vi.fn();
    ornate.activeTool = { name: "RECT", isDrawing: true, cancelDrawing } as never;
    press({ key: "Escape" });
    expect(cancelDrawing).toHaveBeenCalledTimes(1);
    expect(ornate.transformer.nodes()).toHaveLength(1);

    ornate.activeTool = { name: "SELECT" } as never;
    press({ key: "Escape" });
    expect(ornate.transformer.nodes()).toHaveLength(0);
  });

  it("Enter finishes a path in progress", () => {
    mount();
    const finishDrawing = vi.fn();
    ornate.activeTool = { name: "PATH", isDrawing: true, finishDrawing } as never;
    press({ key: "Enter" });
    expect(finishDrawing).toHaveBeenCalledTimes(1);
  });

  describe("editing a selected text", () => {
    const addText = (id: string, extra: Record<string, unknown> = {}) => {
      ornate.addShape([new Text({ id, text: "Hello", x: 0, y: 0, fontSize: 18, ...extra })]);
      ornate.transformer.setSelectedNodes([ornate.getNodeById(id)] as never);
    };
    const spyOnEdit = () =>
      vi.spyOn(ornate.tools.TEXT, "onTextEdit").mockImplementation(() => undefined);

    it("Enter starts editing the one selected text", () => {
      mount();
      addText("t");
      const edit = spyOnEdit();
      expect(press({ key: "Enter" }).defaultPrevented).toBe(true);
      expect(edit).toHaveBeenCalledWith(ornate.getNodeById("t"));
    });

    it("typing on a selected text does nothing", () => {
      mount();
      addText("t");
      const edit = spyOnEdit();
      for (const key of ["a", "Z", "1", " ", "F2"]) {
        expect(press({ key }).defaultPrevented).toBe(false);
      }
      expect(edit).not.toHaveBeenCalled();
    });

    it("Enter does nothing for a locked text, in view-only mode, or without exactly one text", () => {
      mount();
      const edit = spyOnEdit();
      addText("locked", { locked: true });
      press({ key: "Enter" });

      ornate.addShape([new Rect({ id: "r", x: 0, y: 0, width: 5, height: 5 })]);
      ornate.transformer.setSelectedNodes([ornate.getNodeById("r")] as never);
      press({ key: "Enter" });

      addText("a");
      addText("b");
      ornate.transformer.setSelectedNodes(
        [ornate.getNodeById("a"), ornate.getNodeById("b")] as never,
        false
      );
      press({ key: "Enter" });

      ornate.transformer.setSelectedNodes([ornate.getNodeById("a")] as never);
      ornate.setReadOnly(true);
      press({ key: "Enter" });
      expect(edit).not.toHaveBeenCalled();
    });
  });

  it("copy then paste duplicates; select all picks top-level units", () => {
    mount();
    addAndSelect("a", "b");
    mod("c");
    expect(hasClipboardContent()).toBe(true);
    ornate.transformer.setSelectedNodes([]);
    mod("v");
    const count = ornate.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize).length;
    expect(count).toBeGreaterThan(2);
    mod("a");
    expect(ornate.transformer.nodes().length).toBe(count);
  });

  describe("text inside a card", () => {
    const addCard = (text = "SITE_A.L4.CO.CDN7L964") => {
      const card = document.createElement("div");
      card.setAttribute("data-native-select", "");
      card.tabIndex = -1;
      const title = document.createElement("span");
      title.textContent = text;
      const description = document.createElement("p");
      description.textContent = "DR-724 TOP INTERFACE";
      card.append(title, description);
      document.body.appendChild(card);
      return { card, title, description };
    };

    afterEach(() => {
      window.getSelection()?.removeAllRanges();
    });

    it("leaves copy, cut and paste to the browser, even with shapes selected", () => {
      mount();
      addAndSelect("a");
      const { card } = addCard();

      for (const key of ["c", "x", "v"]) {
        expect(mod(key, {}, card).defaultPrevented).toBe(false);
      }
      expect(hasClipboardContent()).toBe(false);
      expect(deleteShapes).not.toHaveBeenCalled();
      expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
      expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a"]);
    });

    it("treats keys from any element inside the card as the card's", () => {
      mount();
      addAndSelect("a");
      const { title } = addCard();
      expect(mod("c", {}, title).defaultPrevented).toBe(false);
      expect(hasClipboardContent()).toBe(false);
    });

    it("Cmd/Ctrl+A selects the card's text, not the shapes", () => {
      mount();
      ornate.addShape([new Rect({ id: "a", type: "RECT", x: 0, y: 0, width: 10, height: 10 })]);
      const { card } = addCard();

      expect(mod("a", {}, card).defaultPrevented).toBe(true);

      expect(ornate.transformer.nodes()).toEqual([]);
      const selection = window.getSelection();
      expect(selection?.isCollapsed).toBe(false);
      expect(selection?.toString()).toContain("SITE_A.L4.CO.CDN7L964");
      expect(selection?.toString()).toContain("DR-724 TOP INTERFACE");
    });

    it("leaves copy to the browser while card text is selected, even from the page body", () => {
      mount();
      addAndSelect("a");
      const { title } = addCard();
      window.getSelection()?.selectAllChildren(title);

      expect(mod("c").defaultPrevented).toBe(false);
      expect(hasClipboardContent()).toBe(false);
      // select-all keeps working on that card instead of selecting the page
      expect(mod("a").defaultPrevented).toBe(true);
      expect(window.getSelection()?.toString()).toContain("DR-724 TOP INTERFACE");
      expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a"]);
    });

    it("ignores text that is still selected in a card once the key comes from the blueprint", () => {
      mount();
      addAndSelect("a");
      const { title } = addCard();
      window.getSelection()?.selectAllChildren(title);

      const canvasTarget = ornate.stage.container();
      expect(mod("c", {}, canvasTarget).defaultPrevented).toBe(true);
      expect(hasClipboardContent()).toBe(true);
    });

    it("blueprint shortcuts are unchanged when the key does not come from a card", () => {
      mount();
      addAndSelect("a", "b");
      expect(mod("c").defaultPrevented).toBe(true);
      expect(hasClipboardContent()).toBe(true);
      expect(mod("a").defaultPrevented).toBe(true);
      expect(ornate.transformer.nodes().length).toBe(2);
      expect(window.getSelection()?.isCollapsed ?? true).toBe(true);
    });

    it("still handles other keys, such as Delete, from a card", () => {
      mount();
      addAndSelect("a");
      const { card } = addCard();
      expect(press({ key: "Delete" }, card).defaultPrevented).toBe(true);
      expect(deleteShapes).toHaveBeenCalledTimes(1);
    });
  });

  it("paste cascades from the copied shapes even while the pointer is over the canvas", () => {
    mount();
    addAndSelect("a");
    mod("c");
    vi.spyOn(ornate.host, "matches").mockReturnValue(true);
    const xs = [1, 2, 3].map(() => {
      mod("v");
      return ornate.transformer.nodes()[0].x();
    });
    expect(xs).toEqual([20, 40, 60]);
  });

  it("still works when a React ancestor stops keydown propagation (BlueprintPage does)", () => {
    mount();
    addAndSelect("a");
    const { getByRole } = render(
      <div onKeyDown={(e) => e.stopPropagation()}>
        <button type="button">canvas</button>
      </div>
    );
    const button = getByRole("button");
    button.focus();
    expect(press({ key: "Delete" }, button).defaultPrevented).toBe(true);
    expect(deleteShapes).toHaveBeenCalledTimes(1);
    press({ key: "ArrowRight" }, button);
    expect(ornate.getNodeById("a")?.x()).toBe(1);
    ornate.addShape([new Rect({ id: "u", x: 0, y: 0, width: 5, height: 5 })]);
    ornate.emitSaveEvent({ history: "Draw" });
    expect(mod("z", {}).defaultPrevented).toBe(true);
  });

  it("leaves arrow keys to open menus", () => {
    mount();
    addAndSelect("a");
    const menu = document.createElement("div");
    menu.setAttribute("role", "menu");
    const item = document.createElement("button");
    menu.append(item);
    document.body.append(menu);
    item.focus();
    expect(press({ key: "ArrowRight" }, item).defaultPrevented).toBe(false);
    expect(ornate.getNodeById("a")?.x()).toBe(0);
  });

  it("removes its listener on unmount", () => {
    const { unmount } = mount();
    addAndSelect("a");
    unmount();
    press({ key: "Delete" });
    expect(deleteShapes).not.toHaveBeenCalled();
  });

  describe("on a locked selection", () => {
    let attempts: Mock<() => void>;

    beforeEach(() => {
      mount();
      addAndSelect("a");
      ornate.getNodeById("a")?.setAttr("locked", true);
      attempts = vi.fn<() => void>();
      ornate.stage.on(LOCKED_ATTEMPT_EVENT, attempts);
    });

    it("explains a blocked nudge once per press, however long the key is held", () => {
      expect(press({ key: "ArrowRight" }).defaultPrevented).toBe(true);
      press({ key: "ArrowRight", repeat: true });
      press({ key: "ArrowRight", repeat: true });
      expect(ornate.getNodeById("a")?.x()).toBe(0);
      expect(attempts).toHaveBeenCalledTimes(1);
      press({ key: "ArrowDown" });
      expect(attempts).toHaveBeenCalledTimes(2);
    });

    it("explains a blocked cut or arrange", () => {
      mod("x");
      mod("]", { code: "BracketRight" });
      expect(deleteShapes).not.toHaveBeenCalled();
      expect(attempts).toHaveBeenCalledTimes(2);
    });

    it("hands Delete on locked items to the delete path, which asks before deleting", () => {
      press({ key: "Delete" });
      expect(deleteShapes).toHaveBeenCalledTimes(1);
      expect(deleteShapes.mock.calls[0][0].map((n: { id(): string }) => n.id())).toEqual(["a"]);
      expect(attempts).not.toHaveBeenCalled();
    });

    it("stays quiet when the key is blocked for another reason", () => {
      ornate.getNodeById("a")?.setAttr("locked", false);
      ornate.readOnly = true;
      press({ key: "ArrowRight" });
      press({ key: "Delete" });
      expect(attempts).not.toHaveBeenCalled();
      expect(deleteShapes).not.toHaveBeenCalled();
    });
  });
  describe("view-only blueprint", () => {
    beforeEach(() => {
      mount();
      addAndSelect("a");
      ornate.setReadOnly(true);
    });

    it("changes nothing and stays quiet", () => {
      const attempts = vi.fn();
      ornate.stage.on(LOCKED_ATTEMPT_EVENT, attempts);
      press({ key: "Backspace" });
      press({ key: "ArrowRight" });
      mod("x");
      mod("v");
      expect(deleteShapes).not.toHaveBeenCalled();
      expect(ornate.getNodeById("a")?.x()).toBe(0);
      expect(attempts).not.toHaveBeenCalled();
    });

    it("leaves the arrange keys to the browser (Cmd+[ is Back)", () => {
      expect(mod("]", { code: "BracketRight" }).defaultPrevented).toBe(false);
    });
  });

  it("Cmd/Ctrl+A from a menu never selects the page, but text fields and dialogs keep it", () => {
    mount();
    addAndSelect("a");
    const menu = document.createElement("div");
    menu.setAttribute("role", "menu");
    const item = document.createElement("button");
    menu.append(item);
    const input = document.createElement("input");
    document.body.append(menu, input);

    expect(mod("a", {}, item).defaultPrevented).toBe(true);
    expect(mod("a", {}, input).defaultPrevented).toBe(false);

    const dialog = document.createElement("div");
    dialog.setAttribute("role", "dialog");
    const dialogText = document.createElement("p");
    dialog.append(dialogText);
    document.body.append(dialog);
    expect(mod("a", {}, dialogText).defaultPrevented).toBe(false);
  });
});
