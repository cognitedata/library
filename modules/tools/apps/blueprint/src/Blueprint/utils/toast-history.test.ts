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
    /** Mirrors CanvasHistory: depth is restored (listeners notified) before onRedo runs. */
    redo(depth: number) {
      this.setDepth(depth);
      for (const e of attached) e.onRedo?.();
    },
  };
}

describe("bindToastToHistoryStep", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("hides the toast once the undo depth drops below the step's depth, then unsubscribes", () => {
    const history = fakeHistory(3);
    const hideToast = vi.fn();
    bindToastToHistoryStep({ history, hideToast, toastId: "t" });

    history.setDepth(4);
    history.setDepth(3);
    expect(hideToast).not.toHaveBeenCalled();

    history.setDepth(2);
    expect(hideToast).toHaveBeenCalledWith("t");
    expect(history.listenerCount()).toBe(0);
  });

  it("can be unbound", () => {
    const history = fakeHistory(1);
    const hideToast = vi.fn();
    const unbind = bindToastToHistoryStep({ history, hideToast, toastId: "t" });
    unbind();
    history.setDepth(0);
    expect(hideToast).not.toHaveBeenCalled();
  });

  it("stops watching after the toast lifetime", () => {
    vi.useFakeTimers();
    const history = fakeHistory(1);
    const hideToast = vi.fn();
    bindToastToHistoryStep({
      history,
      hideToast,
      toastId: "t",
      lifetimeMs: 6000,
    });
    vi.advanceTimersByTime(6000);
    expect(history.listenerCount()).toBe(0);
    history.setDepth(0);
    expect(hideToast).not.toHaveBeenCalled();
  });
});

describe("showHistoryStepToast", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("shows the toast and hides it when the step is undone", () => {
    const history = fakeHistory(2);
    const showToast = vi.fn(() => "toast-1");
    const hideToast = vi.fn();
    showHistoryStepToast({
      toast: { title: "Added 1 document", variant: "success" as const },
      history,
      showToast,
      hideToast,
    });
    expect(showToast).toHaveBeenCalledTimes(1);
    history.setDepth(1);
    expect(hideToast).toHaveBeenCalledWith("toast-1");
  });

  it("shows the same toast again when the step is redone, and hides it on the next undo", () => {
    const history = fakeHistory(2);
    const showToast = vi.fn(() => "toast-1");
    const hideToast = vi.fn();
    const toast = { title: "Added 1 document", variant: "success" as const };
    showHistoryStepToast({ toast, history, showToast, hideToast });

    history.setDepth(1);
    expect(hideToast).toHaveBeenCalledTimes(1);
    expect(showToast).toHaveBeenCalledTimes(1);

    history.redo(2);
    expect(showToast).toHaveBeenCalledTimes(2);
    expect(showToast).toHaveBeenLastCalledWith(toast);

    history.setDepth(1);
    expect(hideToast).toHaveBeenCalledTimes(2);
  });

  it("returns an unbind for the toast that is currently shown", () => {
    const history = fakeHistory(2);
    const unbind = showHistoryStepToast({
      toast: { title: "Added" },
      history,
      showToast: () => "t",
      hideToast: vi.fn(),
    });
    history.setDepth(1);
    history.redo(2);
    expect(history.listenerCount()).toBe(1);
    unbind();
    expect(history.listenerCount()).toBe(0);
  });

  it("stops watching after the default toast duration", () => {
    vi.useFakeTimers();
    const history = fakeHistory(2);
    const hideToast = vi.fn();
    showHistoryStepToast({
      toast: { title: "Added", variant: "success" as const },
      history,
      showToast: () => "t",
      hideToast,
    });
    vi.advanceTimersByTime(6000);
    expect(history.listenerCount()).toBe(0);
  });

  it("only shows the toast when there is no history", () => {
    const showToast = vi.fn(() => "t");
    const unbind = showHistoryStepToast({
      toast: { title: "Added" },
      history: undefined,
      showToast,
      hideToast: vi.fn(),
    });
    expect(showToast).toHaveBeenCalled();
    expect(() => unbind()).not.toThrow();
  });
});
