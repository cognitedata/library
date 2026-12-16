import { renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  isBlockingSurfaceOpen,
  openBlockingSurface,
  pushDismissible,
  resetBlockingSurfacesForTests,
  useDismissOnEscape,
  useIsBlockingSurfaceOpen,
  useToastsObscured,
} from "./blocking-surfaces";

function pressEscape(target: EventTarget = document.body, init: KeyboardEventInit = {}) {
  const e = new KeyboardEvent("keydown", {
    key: "Escape",
    bubbles: true,
    cancelable: true,
    ...init,
  });
  target.dispatchEvent(e);
  return e;
}

describe("blocking surfaces", () => {
  afterEach(() => {
    resetBlockingSurfacesForTests();
    document.body.innerHTML = "";
  });

  it("counts open surfaces until the last one closes", () => {
    expect(isBlockingSurfaceOpen()).toBe(false);
    const closeModal = openBlockingSurface("modal");
    const closeDrawer = openBlockingSurface("drawer");
    expect(isBlockingSurfaceOpen()).toBe(true);
    closeModal();
    expect(isBlockingSurfaceOpen()).toBe(true);
    closeDrawer();
    expect(isBlockingSurfaceOpen()).toBe(false);
    // Closing twice is harmless.
    closeDrawer();
    expect(isBlockingSurfaceOpen()).toBe(false);
  });

  it("modals leave toasts readable; page overlays obscure them", () => {
    const { result, rerender } = renderHook(() => ({
      open: useIsBlockingSurfaceOpen(),
      obscured: useToastsObscured(),
    }));
    const closeModal = openBlockingSurface("modal");
    rerender();
    expect(result.current).toEqual({ open: true, obscured: false });
    const closeOverlay = openBlockingSurface("overlay");
    rerender();
    expect(result.current).toEqual({ open: true, obscured: true });
    closeOverlay();
    closeModal();
    rerender();
    expect(result.current).toEqual({ open: false, obscured: false });
  });

  it("a must-answer dialog above the overlays obscures toasts too (they sit under its backdrop)", () => {
    const { result, rerender } = renderHook(() => ({
      open: useIsBlockingSurfaceOpen(),
      obscured: useToastsObscured(),
    }));
    const closeBlocking = openBlockingSurface("blocking");
    rerender();
    expect(result.current).toEqual({ open: true, obscured: true });
    closeBlocking();
    rerender();
    expect(result.current).toEqual({ open: false, obscured: false });
  });

  it("the hook registers while active and releases on unmount", () => {
    const { rerender, unmount } = renderHook(({ active }) => useDismissOnEscape(vi.fn(), active), {
      initialProps: { active: false },
    });
    expect(pressEscape().defaultPrevented).toBe(false);
    rerender({ active: true });
    expect(pressEscape().defaultPrevented).toBe(true);
    unmount();
    expect(pressEscape().defaultPrevented).toBe(false);
  });
});

describe("Escape dismiss stack", () => {
  afterEach(() => {
    resetBlockingSurfacesForTests();
    document.body.innerHTML = "";
  });

  it("closes only the most recently opened popup, one per press", () => {
    const card = vi.fn();
    const picker = vi.fn();
    pushDismissible(card);
    pushDismissible(picker);

    pressEscape();
    expect(picker).toHaveBeenCalledTimes(1);
    expect(card).not.toHaveBeenCalled();

    pressEscape();
    expect(card).toHaveBeenCalledTimes(1);
    expect(picker).toHaveBeenCalledTimes(1);
  });

  it("handles Escape before anything else sees it", () => {
    const later = vi.fn();
    document.addEventListener("keydown", later, true);
    pushDismissible(vi.fn());
    const e = pressEscape();
    document.removeEventListener("keydown", later, true);
    expect(e.defaultPrevented).toBe(true);
    expect(later).not.toHaveBeenCalled();
  });

  it("a blocking surface on top keeps Escape for itself, nothing below reacts", () => {
    const relationCard = vi.fn();
    pushDismissible(relationCard);
    const closeModal = openBlockingSurface("modal");
    const modalOwnHandler = vi.fn();
    document.addEventListener("keydown", modalOwnHandler);

    const e = pressEscape();
    expect(relationCard).not.toHaveBeenCalled();
    expect(e.defaultPrevented).toBe(false);
    expect(modalOwnHandler).toHaveBeenCalledTimes(1);

    closeModal();
    pressEscape();
    expect(relationCard).toHaveBeenCalledTimes(1);
    document.removeEventListener("keydown", modalOwnHandler);
  });

  it("a popup opened on top of a surface gets Escape first", () => {
    const closeDrawer = openBlockingSurface("drawer");
    const picker = vi.fn();
    pushDismissible(picker);
    pressEscape();
    expect(picker).toHaveBeenCalledTimes(1);
    expect(isBlockingSurfaceOpen()).toBe(true);
    closeDrawer();
  });

  it("leaves Escape to open listboxes and modified Escape alone", () => {
    const popup = vi.fn();
    pushDismissible(popup);
    const listbox = document.createElement("ul");
    listbox.setAttribute("role", "listbox");
    const option = document.createElement("li");
    listbox.append(option);
    document.body.append(listbox);

    pressEscape(option);
    pressEscape(document.body, { shiftKey: true });
    expect(popup).not.toHaveBeenCalled();
    pressEscape();
    expect(popup).toHaveBeenCalledTimes(1);
  });

  it("ignores other keys", () => {
    const popup = vi.fn();
    pushDismissible(popup);
    document.body.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
    expect(popup).not.toHaveBeenCalled();
  });
});
