import throttle from "lodash/throttle";

import {
  RASTER_CONFIG,
  computeTargetRasterWidth,
  getCrispQuality,
  shouldRerenderRaster,
} from "./raster-config";

export type ViewportWorldRect = {
  x: number;
  y: number;
  w: number;
  h: number;
};

export type FileUrlRasterController = {
  shapeId: string;
  displayW: number;
  displayH: number;
  currentRasterWidth: number;
  isPdf: boolean;
  renderAtScale: (targetWidth: number, maxWidth?: number) => Promise<void>;
  renderDetail?: (viewport: ViewportWorldRect, stageScale: number) => Promise<void>;
  hideDetailIfViewportEscaped?: (viewport: ViewportWorldRect) => void;
};

const rasterControllers = new Map<string, FileUrlRasterController>();

let dwellTimer: ReturnType<typeof setTimeout> | null = null;
let lastDwellState: {
  stageScale: number;
  visibleNodes: VisibleFileUrlNode[];
  viewport: ViewportWorldRect;
} | null = null;

export function registerFileUrlRasterController(controller: FileUrlRasterController): void {
  rasterControllers.set(controller.shapeId, controller);
}

export function unregisterFileUrlRasterController(shapeId: string): void {
  rasterControllers.delete(shapeId);
}

export function getFileUrlRasterControllers(): ReadonlyMap<string, FileUrlRasterController> {
  return rasterControllers;
}

export type VisibleFileUrlNode = {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
};

export function computeFastRasterWidth(displayW: number, stageScale: number): number {
  return computeTargetRasterWidth(
    displayW,
    stageScale,
    RASTER_CONFIG.QUALITY_FAST,
    RASTER_CONFIG.MAX_RASTER_WIDTH
  );
}

export function computeCrispRasterWidth(displayW: number, stageScale: number): number {
  return computeTargetRasterWidth(
    displayW,
    stageScale,
    getCrispQuality(),
    RASTER_CONFIG.MAX_CRISP_RASTER_WIDTH
  );
}

export function updateFileUrlRastersForViewport(
  stageScale: number,
  visibleNodes: VisibleFileUrlNode[],
  viewport: ViewportWorldRect
): void {
  for (const node of visibleNodes) {
    const controller = rasterControllers.get(node.id);
    if (!controller?.isPdf) continue;

    controller.hideDetailIfViewportEscaped?.(viewport);

    const current = controller.currentRasterWidth;
    const fastTarget = computeFastRasterWidth(controller.displayW, stageScale);
    const crispTarget = computeCrispRasterWidth(controller.displayW, stageScale);

    if (fastTarget > current * (1 + RASTER_CONFIG.RERENDER_DELTA)) {
      void controller.renderAtScale(fastTarget, RASTER_CONFIG.MAX_RASTER_WIDTH);
    } else if (current > crispTarget * (1 + RASTER_CONFIG.RERENDER_DELTA)) {
      void controller.renderAtScale(crispTarget, RASTER_CONFIG.MAX_CRISP_RASTER_WIDTH);
    }
  }
}

export function updateCrispRastersForViewport(
  stageScale: number,
  visibleNodes: VisibleFileUrlNode[],
  viewport: ViewportWorldRect
): void {
  for (const node of visibleNodes) {
    const controller = rasterControllers.get(node.id);
    if (!controller?.isPdf) continue;

    const desired = computeCrispRasterWidth(controller.displayW, stageScale);
    const current = controller.currentRasterWidth;

    const basePass = shouldRerenderRaster(current, desired)
      ? controller.renderAtScale(desired, RASTER_CONFIG.MAX_CRISP_RASTER_WIDTH)
      : Promise.resolve();
    void basePass.then(() => controller.renderDetail?.(viewport, stageScale));
  }
}

export const debouncedUpdateFileUrlRasters = throttle(
  (stageScale: number, visibleNodes: VisibleFileUrlNode[], viewport: ViewportWorldRect) => {
    updateFileUrlRastersForViewport(stageScale, visibleNodes, viewport);
    scheduleDwellCrispUpgrade(stageScale, visibleNodes, viewport);
  },
  RASTER_CONFIG.FAST_DEBOUNCE_MS,
  { leading: false, trailing: true }
);

export function scheduleDwellCrispUpgrade(
  stageScale: number,
  visibleNodes: VisibleFileUrlNode[],
  viewport: ViewportWorldRect
): void {
  if (dwellTimer != null) {
    clearTimeout(dwellTimer);
  }
  lastDwellState = { stageScale, visibleNodes, viewport };
  dwellTimer = setTimeout(() => {
    dwellTimer = null;
    if (!lastDwellState) return;
    updateCrispRastersForViewport(
      lastDwellState.stageScale,
      lastDwellState.visibleNodes,
      lastDwellState.viewport
    );
  }, RASTER_CONFIG.DWELL_MS);
}

export function cancelDebouncedFileUrlRasterUpdates(): void {
  debouncedUpdateFileUrlRasters.cancel();
  cancelDwellCrispUpgrade();
}

export function cancelDwellCrispUpgrade(): void {
  if (dwellTimer != null) {
    clearTimeout(dwellTimer);
    dwellTimer = null;
  }
  lastDwellState = null;
}
