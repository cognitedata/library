import { clearClipboard } from "@/ornate/actions/clipboard";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { isMacPlatform } from "@/ornate/shortcuts/registry";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useCanvasShortcuts } from "./useCanvasShortcuts";

function press(
  init: KeyboardEventInit & { key: string },
  target: EventTarget = document.body
): KeyboardEvent {
  const e = new KeyboardEvent("keydown", { bubbles: true, cancelable: true, ...init });
  target.dispatchEvent(e);
  return e;
}

const mod = (key: string, extra: KeyboardEventInit = {}, target: EventTarget = document.body) =>
  press({ key, ...(isMacPlatform() ? { metaKey: true } : { ctrlKey: true }), ...extra }, target);

describe("useCanvasShortcuts", () => {
  let ornate: CogniteOrnate;
  const deleteShapes = vi.fn();

  const mount = () =>
    renderHook(() =>
      useCanvasShortcuts({
        ornateViewerRef: { current: ornate },
        isReady: true,
        canDelete: true,
        deleteShapes,
      })
    );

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

  it("handles undo and redo via keyboard", () => {
    mount();
    ornate.addShape([new Rect({ id: "a", x: 0, y: 0, width: 10, height: 10 })]);
    ornate.emitSaveEvent({ history: "Draw" });
    expect(mod("z").defaultPrevented).toBe(true);
    expect(ornate.getNodeById("a", { silent: true })).toBeUndefined();
    expect(mod("z", { shiftKey: true }).defaultPrevented).toBe(true);
    expect(ornate.getNodeById("a", { silent: true })).toBeDefined();
  });

  it("does not intercept shortcuts inside text inputs", () => {
    mount();
    const text = document.createElement("input");
    document.body.appendChild(text);
    expect(mod("z", { shiftKey: true }, text).defaultPrevented).toBe(false);
    press({ key: "Backspace" }, text);
    expect(deleteShapes).not.toHaveBeenCalled();
  });
});
