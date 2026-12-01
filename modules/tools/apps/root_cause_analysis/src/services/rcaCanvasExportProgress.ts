export interface RcaCanvasExportProgress {
  message: string;
  percent: number;
}

export const POPULATE_PROGRESS_MIN = 40;
export const POPULATE_PROGRESS_MAX = 95;

export function scalePopulateProgress(localPercent: number): number {
  const clamped = Math.max(0, Math.min(100, localPercent));
  const range = POPULATE_PROGRESS_MAX - POPULATE_PROGRESS_MIN;
  return POPULATE_PROGRESS_MIN + Math.round((clamped / 100) * range);
}

export const RCA_CANVAS_EXPORT_STEPS = {
  preparingCatalog: {
    message: 'Preparing evidence catalog…',
    percent: 8,
  },
  checkingName: {
    message: 'Checking for existing canvases…',
    percent: 18,
  },
  creatingCanvas: {
    message: 'Creating industrial canvas…',
    percent: 28,
  },
  resettingCanvas: {
    message: 'Resetting existing canvas…',
    percent: 28,
  },
  resolvingLink: {
    message: 'Resolving Fusion link…',
    percent: 35,
  },
  complete: {
    message: 'Canvas ready',
    percent: 100,
  },
} as const satisfies Record<string, RcaCanvasExportProgress>;

export const POPULATE_RCA_CANVAS_STEPS = {
  analyzing: {
    message: 'Analyzing RCA layout and selecting evidence…',
    localPercent: 5,
  },
  resolvingLayout: {
    message: 'Placing RCA pathway cards…',
    localPercent: 30,
  },
  buildingSections: {
    message: 'Building notification timeline and asset sections…',
    localPercent: 55,
  },
  writingItems: {
    message: 'Writing items to canvas…',
    localPercent: 80,
  },
} as const;

export function populateProgressStep(
  step: keyof typeof POPULATE_RCA_CANVAS_STEPS,
): RcaCanvasExportProgress {
  const { message, localPercent } = POPULATE_RCA_CANVAS_STEPS[step];
  return {
    message,
    percent: scalePopulateProgress(localPercent),
  };
}
