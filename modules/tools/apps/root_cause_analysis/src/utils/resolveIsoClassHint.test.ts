import { describe, expect, it } from 'vitest';

import { resolveIsoClassHint } from './resolveIsoClassHint';

import type { ResolvedAsset } from '@/types/asset';

const baseAsset: ResolvedAsset = {
  space: 'cdf_cdm',
  externalId: 'asset-1',
  name: 'Generic Asset',
  description: 'Centrifugal pump unit',
  properties: {},
};

describe('resolveIsoClassHint', () => {
  it('prefers classDescription over equipClass', () => {
    const asset: ResolvedAsset = {
      ...baseAsset,
      properties: { classDescription: 'Heat Exchanger', equipClass: 'Pump' },
    };

    expect(resolveIsoClassHint(asset, null)).toBe('Heat Exchanger');
  });

  it('falls back to asset description and selected asset name', () => {
    expect(resolveIsoClassHint(baseAsset, null)).toBe('Centrifugal pump unit');
    expect(
      resolveIsoClassHint(
        { ...baseAsset, description: '', name: '' },
        { space: 'cdf_cdm', externalId: 'x', name: 'Compressor A' },
      ),
    ).toBe('Compressor A');
  });
});
