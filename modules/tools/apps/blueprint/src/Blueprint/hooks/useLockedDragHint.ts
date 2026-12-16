import { useEffect } from "react";
import type { RefObject } from "react";

import { useOptionalToast } from "@/components/Toast/ToastProvider";
import type { CogniteOrnate } from "@/ornate";
import { LOCKED_ATTEMPT_EVENT } from "@/ornate/lock/frozen";

export const LOCKED_HINT_TITLE = "Locked";
export const LOCKED_HINT_MESSAGE = "This sheet is locked. Unlock it to move, edit or draw on it.";
/** Every blocked attempt shares one toast: a repeat restarts it and counts up (×N). */
export const LOCKED_HINT_DEDUPE_KEY = "locked-sheet-hint";

/** Explains, on every blocked attempt, why moving, editing or drawing on a locked sheet does nothing. */
export function useLockedDragHint(
  ornateViewerRef: RefObject<CogniteOrnate | undefined>,
  isReady: boolean
) {
  const toast = useOptionalToast();
  useEffect(() => {
    const stage = ornateViewerRef.current?.stage;
    if (!stage || !isReady || !toast) return;
    const onAttempt = (event: object) => {
      toast.showToast({
        title: LOCKED_HINT_TITLE,
        message:
          "item" in event && event.item
            ? "This item is locked. Unlock it to move or edit it."
            : LOCKED_HINT_MESSAGE,
        variant: "info",
        duration: 5000,
        dedupeKey: LOCKED_HINT_DEDUPE_KEY,
      });
    };
    stage.on(LOCKED_ATTEMPT_EVENT, onAttempt);
    return () => {
      stage.off(LOCKED_ATTEMPT_EVENT, onAttempt);
    };
  }, [ornateViewerRef, isReady, toast]);
}
