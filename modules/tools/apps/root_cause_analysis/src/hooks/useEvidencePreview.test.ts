import { renderHook } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import {
  evidenceTabForPreviewTarget,
  previewKey,
  useEvidencePreview,
} from '@/hooks/useEvidencePreview';

describe(previewKey.name, () => {
  it('builds a stable key for preview targets', () => {
    const ref = { space: 'cdf_cdm', externalId: 'item-1', name: 'Item 1' };

    expect(previewKey({ kind: 'file', ref })).toBe('file:cdf_cdm:item-1');
    expect(previewKey({ kind: 'timeSeries', ref })).toBe('timeSeries:cdf_cdm:item-1');
  });
});

describe(useEvidencePreview.name, () => {
  it('throws when used outside EvidencePreviewProvider', () => {
    expect(() => renderHook(() => useEvidencePreview())).toThrow(
      'useEvidencePreview must be used within EvidencePreviewProvider',
    );
  });
});

describe(evidenceTabForPreviewTarget.name, () => {
  it('maps preview kinds to evidence workbench tabs', () => {
    const ref = { space: 'cdf_cdm', externalId: 'item-1', name: 'Item 1' };

    expect(evidenceTabForPreviewTarget({ kind: 'file', ref })).toBe('files');
    expect(evidenceTabForPreviewTarget({ kind: 'timeSeries', ref })).toBe('timeSeries');
    expect(evidenceTabForPreviewTarget({ kind: 'notification', ref })).toBe('notifications');
    expect(evidenceTabForPreviewTarget({ kind: 'workOrder', ref })).toBe('workOrders');
    expect(
      evidenceTabForPreviewTarget({
        kind: 'relatedAsset',
        ref: { ...ref, type: 'equipment' },
      }),
    ).toBe('assets');
  });
});
