import type Konva from "konva";
import { useEffect, useRef } from "react";

import { onCanvasRedraw } from "../canvas-motion";

/**
 * Calls `callback` once after each burst of canvas redraws, so a React popup can
 * re-measure the shape it is attached to. The callback must skip state updates when nothing it
 * measured changed.
 */
export function useCanvasRedraw(
  instance: { stage: Konva.Stage } | undefined | null,
  callback: () => void
): void {
  const callbackRef = useRef(callback);
  callbackRef.current = callback;

  useEffect(() => {
    if (!instance) return undefined;
    return onCanvasRedraw(instance, () => callbackRef.current());
  }, [instance]);
}
