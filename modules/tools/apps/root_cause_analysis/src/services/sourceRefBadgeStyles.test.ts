import { describe, expect, it } from 'vitest';

import {
  evidenceTabToSourceRefType,
  getSourceRefBadgeClasses,
  getSourceRefBadgeIconClassName,
} from './sourceRefBadgeStyles';

describe('sourceRefBadgeStyles', () => {
  it('maps evidence tabs to the same cdf source-ref types used in RCA report chips', () => {
    expect(evidenceTabToSourceRefType('files')).toBe('file');
    expect(evidenceTabToSourceRefType('timeSeries')).toBe('timeseries');
    expect(evidenceTabToSourceRefType('workOrders')).toBe('workorder');
    expect(evidenceTabToSourceRefType('notifications')).toBe('notification');
    expect(evidenceTabToSourceRefType('assets')).toBe('asset');
  });

  it('exposes shared chip classes for notifications, assets, and incidents', () => {
    expect(getSourceRefBadgeClasses('notification')).toContain('violet');
    expect(getSourceRefBadgeClasses('asset')).toContain('slate');
    expect(getSourceRefBadgeClasses('incident')).toContain('rose');
    expect(getSourceRefBadgeIconClassName('file')).toContain('emerald');
  });
});
