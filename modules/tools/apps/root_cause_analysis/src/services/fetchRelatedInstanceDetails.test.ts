import { describe, expect, it, vi } from 'vitest';

import { fetchRelatedInstanceDetails } from './fetchRelatedInstanceDetails';

import { ASSET_VIEW, EQUIPMENT_VIEW } from '@/services/cdfViews';
import { getViewPropertyKey } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

const ASSET_VIEW_KEY = getViewPropertyKey({
  type: 'view',
  space: ASSET_VIEW.space,
  externalId: ASSET_VIEW.externalId,
  version: ASSET_VIEW.version,
});
const EQUIPMENT_VIEW_KEY = getViewPropertyKey({
  type: 'view',
  space: EQUIPMENT_VIEW.space,
  externalId: EQUIPMENT_VIEW.externalId,
  version: EQUIPMENT_VIEW.version,
});

describe(fetchRelatedInstanceDetails.name, () => {
  it('retrieves CogniteAsset properties when type is asset', async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: 'cdf_cdm',
          externalId: 'asset-001',
          properties: {
            [ASSET_VIEW.space]: {
              [ASSET_VIEW_KEY]: {
                name: 'Feed line',
                description: 'Upstream asset',
                equipClass: 'Line',
              },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };

    const result = await fetchRelatedInstanceDetails(sdk as never, {
      space: 'cdf_cdm',
      externalId: 'asset-001',
      type: 'asset',
    });

    expect(retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        sources: [
          expect.objectContaining({
            source: expect.objectContaining({ externalId: 'CogniteAsset' }),
          }),
        ],
      }),
    );
    expect(result).toMatchObject({
      externalId: 'asset-001',
      name: 'Feed line',
      description: 'Upstream asset',
      properties: {
        name: 'Feed line',
        description: 'Upstream asset',
        equipClass: 'Line',
      },
    });
  });

  it('retrieves CogniteAsset properties when type is equipment', async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: 'cdf_cdm',
          externalId: 'pump-001',
          properties: {
            [EQUIPMENT_VIEW.space]: {
              [EQUIPMENT_VIEW_KEY]: {
                name: 'Feed Pump',
                description: 'Centrifugal pump',
                serialNumber: 'SN-42',
                manufacturer: 'ACME',
              },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };

    const result = await fetchRelatedInstanceDetails(sdk as never, {
      space: 'cdf_cdm',
      externalId: 'pump-001',
      type: 'equipment',
    });

    expect(retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        sources: [
          expect.objectContaining({
            source: {
              type: 'view',
              space: EQUIPMENT_VIEW.space,
              externalId: 'CogniteAsset',
              version: EQUIPMENT_VIEW.version,
            },
          }),
        ],
      }),
    );
    expect(result).toMatchObject({
      externalId: 'pump-001',
      name: 'Feed Pump',
      description: 'Centrifugal pump',
      properties: {
        serialNumber: 'SN-42',
        manufacturer: 'ACME',
      },
    });
  });

  it('schedules retrieve through cdfTaskRunner', async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: 'cdf_cdm',
          externalId: 'asset-001',
          properties: {
            [ASSET_VIEW.space]: {
              [ASSET_VIEW_KEY]: { name: 'Feed line' },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };
    const schedule = vi.spyOn(cdfTaskRunner, 'schedule');

    await fetchRelatedInstanceDetails(sdk as never, {
      space: 'cdf_cdm',
      externalId: 'asset-001',
      type: 'asset',
    });

    expect(schedule).toHaveBeenCalledTimes(1);
    expect(retrieve).toHaveBeenCalledOnce();
  });

  it('throws when the instance is not found', async () => {
    const sdk = {
      instances: {
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
    };

    await expect(
      fetchRelatedInstanceDetails(sdk as never, {
        space: 'cdf_cdm',
        externalId: 'missing',
        type: 'equipment',
      }),
    ).rejects.toThrow('Equipment not found');
  });
});
