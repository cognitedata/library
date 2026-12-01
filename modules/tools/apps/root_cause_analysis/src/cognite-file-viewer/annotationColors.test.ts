import { describe, expect, it } from 'vitest';

import {
  getAllAnnotationColors,
  getAnnotationColor,
} from '@/cognite-file-viewer/annotationColors';
import type { AnnotationResourceType } from '@/cognite-file-viewer/types';

describe(getAnnotationColor.name, () => {
  it('returns the colour for each known resource type', () => {
    expect(getAnnotationColor('asset')).toEqual({
      stroke: 'rgb(212, 106, 226)',
      hoverFill: 'rgba(212, 106, 226, 0.15)',
    });
    expect(getAnnotationColor('file')).toEqual({
      stroke: 'rgb(255, 135, 70)',
      hoverFill: 'rgba(255, 135, 70, 0.15)',
    });
    expect(getAnnotationColor('unknown')).toEqual({
      stroke: 'rgb(89, 89, 89)',
      hoverFill: 'rgba(89, 89, 89, 0.15)',
    });
  });
});

describe(getAllAnnotationColors.name, () => {
  it('returns every annotation resource type', () => {
    const colors = getAllAnnotationColors();
    const expectedTypes: AnnotationResourceType[] = [
      'asset',
      'file',
      'timeSeries',
      'sequence',
      'event',
      'diagram',
      'unknown',
    ];

    expect(Object.keys(colors).sort()).toEqual(expectedTypes.sort());
    expect(colors.asset.stroke).toBe('rgb(212, 106, 226)');
  });
});
