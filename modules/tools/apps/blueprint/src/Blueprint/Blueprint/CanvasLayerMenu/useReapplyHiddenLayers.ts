import type Konva from "konva";
import { useEffect, useRef } from "react";

import { useCanvasRedraw } from "@/ornate/react/use-canvas-redraw";
import { type CanvasLayerStatus, reapplyHiddenLayers } from "./layers";

export type ReapplyHiddenLayersViewer =
  | {
      stage: Konva.Stage;
      layers?: { main?: Konva.Layer };
    }
  | undefined
  | null;

/**
 * Re-applies currently hidden layers when new shapes arrive on canvas (e.g. annotation chunks,
 * shapes restored via undo/redo or explode/split).
 *
 * Fast path: zero work and zero queries when all layers are visible.
 * Performance: throttled during pan/zoom; executes immediately when main layer child count changes.
 * Never un-hides shapes the user hid.
 */
export function useReapplyHiddenLayers(
  viewer: ReapplyHiddenLayersViewer,
  layerStatus: CanvasLayerStatus
): void {
  const layerStatusRef = useRef(layerStatus);
  layerStatusRef.current = layerStatus;

  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const lastChildCountRef = useRef<number>(-1);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) {
        clearTimeout(timerRef.current);
        timerRef.current = null;
      }
    };
  }, []);

  useCanvasRedraw(viewer, () => {
    const status = layerStatusRef.current;
    if (status.annotation && status.timeseries) {
      return;
    }

    const stage = viewer?.stage;
    if (!stage) return;

    const mainLayer = viewer?.layers?.main;
    const currentChildCount =
      mainLayer?.children?.length ?? mainLayer?.getChildren?.().length ?? -1;

    // Immediate re-apply when main layer child count changed (e.g. annotation chunk arrived, undo/redo, explode/split)
    if (currentChildCount !== -1 && currentChildCount !== lastChildCountRef.current) {
      lastChildCountRef.current = currentChildCount;
      reapplyHiddenLayers(stage, layerStatusRef.current);
      return;
    }

    // Trailing throttle (150ms) to catch any replacements or group-internal additions
    // without doing O(N) work on every animation frame during pan/zoom.
    if (timerRef.current === null) {
      timerRef.current = setTimeout(() => {
        timerRef.current = null;
        const currentStatus = layerStatusRef.current;
        if (currentStatus.annotation && currentStatus.timeseries) {
          return;
        }
        const activeStage = viewer?.stage;
        if (activeStage) {
          reapplyHiddenLayers(activeStage, currentStatus);
        }
      }, 150);
    }
  });
}
