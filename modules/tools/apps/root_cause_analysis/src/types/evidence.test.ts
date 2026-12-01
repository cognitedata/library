import { describe, expect, it } from 'vitest';

import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import { normalizeParsedEvidence } from '@/types/evidence';

describe(normalizeParsedEvidence.name, () => {
  it('returns empty evidence for non-object payloads', () => {
    expect(normalizeParsedEvidence(null)).toEqual(createEmptyParsedEvidence());
    expect(normalizeParsedEvidence('invalid')).toEqual(createEmptyParsedEvidence());
  });

  it('maps legacy relatedAssets to assets', () => {
    const relatedAssets = [
      { space: 'sp', externalId: 'eq-1', type: 'equipment' as const },
    ];

    expect(normalizeParsedEvidence({ relatedAssets })).toEqual({
      ...createEmptyParsedEvidence(),
      assets: relatedAssets,
    });
  });

  it('prefers assets over relatedAssets when both are present', () => {
    const assets = [{ space: 'sp', externalId: 'a-1', type: 'asset' as const }];
    const relatedAssets = [{ space: 'sp', externalId: 'eq-1', type: 'equipment' as const }];

    expect(normalizeParsedEvidence({ assets, relatedAssets })).toEqual({
      ...createEmptyParsedEvidence(),
      assets,
    });
  });
});
