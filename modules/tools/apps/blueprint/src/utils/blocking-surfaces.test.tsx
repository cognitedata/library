import { renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  isBlockingSurfaceOpen,
  openBlockingSurface,
  resetBlockingSurfacesForTests,
  useDismissOnEscape,
  useIsBlockingSurfaceOpen,
  useToastsObscured,
} from "./blocking-surfaces";

function pressEscape(target: EventTarget = document.body) {
  const e = new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true });
  target.dispatchEvent(e);
  return e;
}

describe("blocking surfaces", () => {
  afterEach(() => {
    resetBlockingSurfacesForTests();
    document.body.innerHTML = "";
  });

  it("tracks open surfaces and distinguishes modal vs overlay/blocking toast obscurity", () => {
    const { result, rerender } = renderHook(() => ({
      open: useIsBlockingSurfaceOpen(),
      obscured: useToastsObscured(),
    }));
    expect(isBlockingSurfaceOpen()).toBe(false);

    const closeModal = openBlockingSurface("modal");
    rerender();
    expect(result.current).toEqual({ open: true, obscured: false });

    const closeOverlay = openBlockingSurface("overlay");
    rerender();
    expect(result.current).toEqual({ open: true, obscured: true });

    closeOverlay();
    closeModal();
    closeModal();
    rerender();
    expect(result.current).toEqual({ open: false, obscured: false });
  });

  it("registers Escape dismissal while active and releases on unmount", () => {
    const onDismiss = vi.fn();
    const { rerender, unmount } = renderHook(
      ({ active }) => useDismissOnEscape(onDismiss, active),
      {
        initialProps: { active: false },
      }
    );
    expect(pressEscape().defaultPrevented).toBe(false);
    rerender({ active: true });
    expect(pressEscape().defaultPrevented).toBe(true);
    expect(onDismiss).toHaveBeenCalledTimes(1);
    unmount();
    expect(pressEscape().defaultPrevented).toBe(false);
  });
});
