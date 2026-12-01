import { describe, expect, it } from 'vitest';

import { evidencePreviewTitle } from '@/utils/evidencePreviewTitle';

describe(evidencePreviewTitle.name, () => {
  it('prefers name, then description, then externalId', () => {
    expect(
      evidencePreviewTitle({
        kind: 'file',
        ref: { space: 's', externalId: 'file-1', name: 'Manual' },
      }),
    ).toBe('Manual');

    expect(
      evidencePreviewTitle({
        kind: 'file',
        ref: { space: 's', externalId: 'file-2', description: 'Pump manual' },
      }),
    ).toBe('Pump manual');

    expect(
      evidencePreviewTitle({
        kind: 'file',
        ref: { space: 's', externalId: 'file-3' },
      }),
    ).toBe('file-3');
  });
});
