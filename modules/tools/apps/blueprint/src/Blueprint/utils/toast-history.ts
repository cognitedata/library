import { defaultToastDuration } from "@/components/Toast/Toast";
import type { ToastVariant } from "@/components/Toast/Toast";
import type { HistoryState, StepEffects } from "@/ornate/history/canvas-history";

type HistorySource = {
  getState: () => HistoryState;
  subscribe: (listener: () => void) => () => void;
  attachToLastStep?: (effects: StepEffects) => boolean;
};

type BindOptions = {
  history: HistorySource;
  hideToast: (id: string) => void;
  toastId: string;
  /** Stop watching after this long (the toast's own duration), so a closed toast is left alone. */
  lifetimeMs?: number;
};

/**
 * Hides an undoable toast as soon as the history step it announces is undone - by the toolbar,
 * Cmd+Z or the toast's own Undo. Call it right after the step was recorded. Returns an unbind
 * function; it also unbinds itself after the toast was hidden or `lifetimeMs` passed.
 */
export function bindToastToHistoryStep({
  history,
  hideToast,
  toastId,
  lifetimeMs,
}: BindOptions): () => void {
  const stepDepth = history.getState().undoDepth;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let unsubscribe: (() => void) | undefined;

  const unbind = () => {
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    unsubscribe?.();
    unsubscribe = undefined;
  };

  unsubscribe = history.subscribe(() => {
    if (history.getState().undoDepth >= stepDepth) return;
    hideToast(toastId);
    unbind();
  });
  if (lifetimeMs !== undefined) timer = setTimeout(unbind, lifetimeMs);
  return unbind;
}

type ToastWithLifetime = {
  variant?: ToastVariant;
  duration?: number;
  title?: string;
};

/**
 * Shows a toast that announces an already-recorded history step and hides it when that step is
 * undone, and shows it again (same options) when that step is redone. Returns the unbind function
 * of the currently shown toast (call it before showing the next toast of the same kind).
 */
export function showHistoryStepToast<T extends ToastWithLifetime>({
  toast,
  history,
  showToast,
  hideToast,
}: {
  toast: T;
  history: HistorySource | undefined;
  showToast: (toast: T) => string;
  hideToast: (id: string) => void;
}): () => void {
  if (!history) {
    showToast(toast);
    return () => {};
  }
  const duration = toast.duration ?? defaultToastDuration(toast.variant ?? "info");
  const show = () =>
    bindToastToHistoryStep({
      history,
      hideToast,
      toastId: showToast(toast),
      lifetimeMs: duration > 0 ? duration : undefined,
    });
  let unbind = show();
  history.attachToLastStep?.({
    onRedo: () => {
      unbind();
      unbind = show();
    },
  });
  return () => unbind();
}
