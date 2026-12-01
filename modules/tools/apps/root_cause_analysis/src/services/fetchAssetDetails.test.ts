import { describe, expect, it, vi } from 'vitest';

import { fetchAssetDetails } from './fetchAssetDetails';

import { ASSET_VIEW } from '@/services/cdfViews';
import { getViewPropertyKey } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

const ASSET_VIEW_KEY = getViewPropertyKey({
  type: 'view',
  space: ASSET_VIEW.space,
  externalId: ASSET_VIEW.externalId,
  version: ASSET_VIEW.version,
});

describe('fetchAssetDetails', () => {
  it('retrieves asset properties and maps scalar fields', async () => {
    const sdk = {
      instances: {
        retrieve: vi.fn().mockResolvedValue({
          items: [
            {
              space: 'cdf_cdm',
              externalId: 'pump-001',
              properties: {
                [ASSET_VIEW.space]: {
                  [ASSET_VIEW_KEY]: {
                    name: 'Feed Pump',
                    description: 'Centrifugal pump',
                    equipClass: 'Pump',
                    path: [{ externalId: 'root' }],
                  },
                },
              },
            },
          ],
        }),
      },
    };

    const result = await fetchAssetDetails(sdk as never, {
      space: 'cdf_cdm',
      externalId: 'pump-001',
    });

    expect(result).toEqual({
      space: 'cdf_cdm',
      externalId: 'pump-001',
      name: 'Feed Pump',
      description: 'Centrifugal pump',
      properties: {
        name: 'Feed Pump',
        description: 'Centrifugal pump',
        equipClass: 'Pump',
      },
    });
  });

  it('throws when the asset is not found', async () => {
    const sdk = {
      instances: {
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
    };

    await expect(
      fetchAssetDetails(sdk as never, {
        space: 'cdf_cdm',
        externalId: 'missing',
      }),
    ).rejects.toThrow('Asset not found');
  });
});
