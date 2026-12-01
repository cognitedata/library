import { describe, expect, it, vi } from 'vitest';

import { FILE_VIEW, NOTIFICATION_VIEW, WORK_ORDER_VIEW } from '@/services/cdfViews';
import {
  enrichedToInstanceRef,
  extractLinkedAssetRefs,
  fetchInstanceDetails,
  retrieveInstanceByIds,
} from '@/services/fetchInstanceDetails';
import type { EnrichedInstance } from '@/services/fetchInstanceDetails';
import type * as FileCategoryModule from '@/services/fileCategory';
import { enrichInstancesWithFileCategories } from '@/services/fileCategory';
import { getViewPropertyKey } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

vi.mock('@/services/fileCategory', async (importOriginal) => {
  const actual = await importOriginal<typeof FileCategoryModule>();
  return {
    ...actual,
    enrichInstancesWithFileCategories: vi.fn(
      async (_client, instances: EnrichedInstance[]) => instances,
    ),
  };
});

const notificationViewKey = getViewPropertyKey(NOTIFICATION_VIEW);
const workOrderViewKey = getViewPropertyKey(WORK_ORDER_VIEW);

describe(extractLinkedAssetRefs.name, () => {
  it('collects unique asset refs from assets, asset, and mainAsset fields', () => {
    const refs = extractLinkedAssetRefs({
      assets: [{ space: 'cdf_cdm', externalId: 'a-1' }],
      asset: [{ space: 'cdf_cdm', externalId: 'a-1' }],
      mainAsset: [{ space: 'cdf_cdm', externalId: 'a-2' }],
    });

    expect(refs).toEqual([
      { space: 'cdf_cdm', externalId: 'a-1' },
      { space: 'cdf_cdm', externalId: 'a-2' },
    ]);
  });

  it('reads refs from connection list wrappers', () => {
    const refs = extractLinkedAssetRefs({
      assets: {
        items: [{ space: 'cdf_cdm', externalId: 'wrapped-asset' }],
      },
    });

    expect(refs).toEqual([{ space: 'cdf_cdm', externalId: 'wrapped-asset' }]);
  });
});

describe(fetchInstanceDetails.name, () => {
  it('retrieves notification instances and maps enriched properties', async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: NOTIFICATION_VIEW.space,
          externalId: 'n-1',
          properties: {
            [NOTIFICATION_VIEW.space]: {
              [notificationViewKey]: {
                name: 'Leak alarm',
                description: 'Seal leak',
                sourceCreatedTime: '2026-07-01T12:00:00Z',
              },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };

    const results = await fetchInstanceDetails(
      sdk as never,
      [{ space: NOTIFICATION_VIEW.space, externalId: 'n-1' }],
      'notification',
    );

    expect(results).toEqual([
      expect.objectContaining({
        space: NOTIFICATION_VIEW.space,
        externalId: 'n-1',
        name: 'Leak alarm',
        description: 'Seal leak',
        sourceCreatedTime: '2026-07-01T12:00:00Z',
        properties: {
          sourceCreatedTime: '2026-07-01T12:00:00Z',
        },
      }),
    ]);
  });

  it('retrieves work order instances via WorkOrder from cdfViews', async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: WORK_ORDER_VIEW.space,
          externalId: 'wo-1',
          properties: {
            [WORK_ORDER_VIEW.space]: {
              [workOrderViewKey]: {
                name: 'PM02 inspection',
                description: 'Routine check',
                scheduledStartTime: '2026-07-15T08:00:00Z',
              },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };

    const results = await fetchInstanceDetails(
      sdk as never,
      [{ space: WORK_ORDER_VIEW.space, externalId: 'wo-1' }],
      'workOrder',
    );

    expect(results).toEqual([
      expect.objectContaining({
        space: WORK_ORDER_VIEW.space,
        externalId: 'wo-1',
        name: 'PM02 inspection',
        description: 'Routine check',
      }),
    ]);
    expect(retrieve).toHaveBeenCalledWith(
      expect.objectContaining({
        sources: [
          expect.objectContaining({
            source: expect.objectContaining({
              space: WORK_ORDER_VIEW.space,
              externalId: WORK_ORDER_VIEW.externalId,
              version: WORK_ORDER_VIEW.version,
            }),
          }),
        ],
      }),
    );
  });

  it('skips refs with missing space and does not call retrieve for them', async () => {
    const retrieve = vi.fn().mockResolvedValue({ items: [] });
    const sdk = { instances: { retrieve } };
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});

    const results = await fetchInstanceDetails(
      sdk as never,
      [{ space: '  ', externalId: 'missing-space' }],
      'notification',
    );

    expect(results).toEqual([]);
    expect(retrieve).not.toHaveBeenCalled();
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });

  it('enriches file instances and delegates category enrichment', async () => {
    const fileViewKey = getViewPropertyKey(FILE_VIEW);
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: 'cdf_cdm',
          externalId: 'file-1',
          properties: {
            [FILE_VIEW.space]: {
              [fileViewKey]: {
                name: 'Inspection report',
                description: 'PDF',
              },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };

    const results = await fetchInstanceDetails(
      sdk as never,
      [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Fallback' }],
      'file',
    );

    expect(results).toEqual([
      expect.objectContaining({
        externalId: 'file-1',
        name: 'Inspection report',
        description: 'PDF',
      }),
    ]);
    expect(enrichInstancesWithFileCategories).toHaveBeenCalledOnce();
  });

  it('schedules retrieve calls through cdfTaskRunner', async () => {
    const retrieve = vi.fn().mockResolvedValue({ items: [] });
    const sdk = { instances: { retrieve } };
    const schedule = vi.spyOn(cdfTaskRunner, 'schedule');

    await fetchInstanceDetails(
      sdk as never,
      [{ space: NOTIFICATION_VIEW.space, externalId: 'n-1' }],
      'notification',
    );

    expect(schedule).toHaveBeenCalled();
    expect(retrieve).toHaveBeenCalledOnce();
  });
});

describe(retrieveInstanceByIds.name, () => {
  it('returns the first enriched instance for a single ref', async () => {
    const retrieve = vi.fn().mockResolvedValue({
      items: [
        {
          space: NOTIFICATION_VIEW.space,
          externalId: 'n-9',
          properties: {
            [NOTIFICATION_VIEW.space]: {
              [notificationViewKey]: { name: 'Alarm' },
            },
          },
        },
      ],
    });
    const sdk = { instances: { retrieve } };

    const result = await retrieveInstanceByIds(
      sdk as never,
      'notification',
      NOTIFICATION_VIEW.space,
      'n-9',
    );

    expect(result).toMatchObject({
      externalId: 'n-9',
      name: 'Alarm',
    });
  });

  it('returns null when retrieve yields no items', async () => {
    const sdk = {
      instances: {
        retrieve: vi.fn().mockResolvedValue({ items: [] }),
      },
    };

    const result = await retrieveInstanceByIds(
      sdk as never,
      'notification',
      NOTIFICATION_VIEW.space,
      'missing',
    );

    expect(result).toBeNull();
  });
});

describe(enrichedToInstanceRef.name, () => {
  it('maps enriched fields back to an instance ref', () => {
    expect(
      enrichedToInstanceRef({
        space: 'cdf_cdm',
        externalId: 'file-1',
        name: 'Report',
        description: 'PDF',
        properties: {},
        fileCategory: { name: 'Manuals', space: 'models', externalId: 'cat-1' },
      }),
    ).toEqual({
      space: 'cdf_cdm',
      externalId: 'file-1',
      name: 'Report',
      description: 'PDF',
      fileCategory: { name: 'Manuals', space: 'models', externalId: 'cat-1' },
    });
  });
});
