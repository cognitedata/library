import { describe, expect, it } from 'vitest';

import * as canvasBuilder from './index';

describe('canvas-builder public surface', () => {
  it('exports only what the RCA app imports', () => {
    expect(Object.keys(canvasBuilder).sort()).toEqual([
      'DEFAULT_CANVAS_CONFIG',
      'appendPlacedCanvasItems',
      'createEmptyCanvas',
      'findCanvasesByNamePrefix',
      'resetCanvasShell',
      'resolveCanvasFusionLink',
      'selectUniqueCanvasName',
      'uniqueCanvasName',
    ]);
  });
});
