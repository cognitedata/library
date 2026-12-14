import { useEffect, useReducer } from "react";

import type { CogniteOrnate } from "@/ornate/ornate";

/** Re-renders after every canvas change (an edit, undo, redo), so UI read from shapes stays current. */
export function useRefreshOnSave(
  instance: Pick<CogniteOrnate, "stage" | "SAVE_EVENT"> | null | undefined
): void {
  const [, refresh] = useReducer((revision: number) => revision + 1, 0);
  useEffect(() => {
    if (!instance) return undefined;
    instance.stage.on(instance.SAVE_EVENT, refresh);
    return () => {
      instance.stage.off(instance.SAVE_EVENT, refresh);
    };
  }, [instance]);
}
