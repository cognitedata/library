import { describe, expect, it } from 'vitest';

import {
  populateProgressStep,
  scalePopulateProgress,
} from '@/services/rcaCanvasExportProgress';

describe(scalePopulateProgress.name, () => {
  it('maps local progress into the populate range', () => {
    expect(scalePopulateProgress(0)).toBe(40);
    expect(scalePopulateProgress(100)).toBe(95);
    expect(scalePopulateProgress(50)).toBe(68);
  });
});

describe(populateProgressStep.name, () => {
  it('returns scaled progress for populate steps', () => {
    expect(populateProgressStep('writingItems')).toEqual({
      message: 'Writing items to canvas…',
      percent: 84,
    });
  });
});
