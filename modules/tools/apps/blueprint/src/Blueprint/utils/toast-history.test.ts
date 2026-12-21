import type { HistoryState, StepEffects } from "@/ornate/history/canvas-history";
import { afterEach, describe, expect, it, vi } from "vitest";
import { bindToastToHistoryStep, showHistoryStepToast } from "./toast-history";

function fakeHistory(undoDepth: number) {
  let state = { undoDepth } as HistoryState;
  const listeners = new Set<() => void>();
  const attached: StepEffects[] = [];
  return {
    getState: () => state,
    subscribe: (l: () => void) => {
      listeners.add(l);
      return () => listeners.delete(l);
    },
    setDepth(next: number) {
      state = { ...state, undoDepth: next };
      for (const l of [...listeners]) l();
    },
    listenerCount: () => listeners.size,
    attachToLastStep: (effects: StepEffects) => {
      attached.push(effects);
      return true;
    },
    redo(depth: number) {
      this.setDepth(depth);
      for (const e of attached) e.onRedo?.();
    },
  };
}

describe("toast-history", () => {
  afterEach(() => vi.useRealTimers());

  it("hides on undo, re-shows on redo, and unsubscribes after lifetime", () => {
    vi.useFakeTimers();
    const history = fakeHistory(2);
    const showToast = vi.fn(() => "toast-1");
    const hideToast = vi.fn();
    showHistoryStepToast({ toast: { title: "Added" }, history, showToast, hideToast });
    history.setDepth(1);
    expect(hideToast).toHaveBeenCalledWith("toast-1");
    history.redo(2);
    expect(showToast).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(6000);
    expect(history.listenerCount()).toBe(0);
  });

  it("can be manually unbound", () => {
    const history = fakeHistory(1);
    const hideToast = vi.fn();
    const unbind = bindToastToHistoryStep({ history, hideToast, toastId: "t" });
    unbind();
    history.setDepth(0);
    expect(hideToast).not.toHaveBeenCalled();
  });
});
