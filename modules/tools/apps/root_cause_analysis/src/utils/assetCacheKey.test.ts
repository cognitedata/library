import { describe, expect, it } from 'vitest';

import { assetCacheKey } from '@/utils/assetCacheKey';

describe(assetCacheKey.name, () => {
  it('combines space and external id', () => {
    expect(assetCacheKey('cdf_cdm', 'pump-001')).toBe('cdf_cdm:pump-001');
  });
});
