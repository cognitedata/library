import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';

import { NOTIFICATION_VIEW } from '@/services/cdfViews';
import {
  buildNotificationAssetRelationFilters,
  fetchNotificationsForAsset,
} from '@/services/fetchNotificationsForAsset';
import { getViewPropertyKey } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

describe('fetchNotificationsForAsset', () => {
  it('queries CogniteNotification via asset single relation', async () => {
    const list = vi.fn().mockResolvedValue({ items: [] });
    const sdk = { instances: { list } } as unknown as CogniteClient;
    const viewKey = getViewPropertyKey({
      type: 'view',
      space: NOTIFICATION_VIEW.space,
      externalId: NOTIFICATION_VIEW.externalId,
      version: NOTIFICATION_VIEW.version,
    });

    await fetchNotificationsForAsset(sdk, 'valhall-assets', 'pump-1');

    expect(list).toHaveBeenCalledOnce();
    const request = list.mock.calls[0]?.[0] as {
      filter: { equals: Record<string, unknown> };
    };

    expect(request.filter).toEqual({
      equals: {
        property: [NOTIFICATION_VIEW.space, viewKey, 'asset'],
        value: { space: 'valhall-assets', externalId: 'pump-1' },
      },
    });
  });

  it('returns empty notifications with warning when the query fails', async () => {
    const list = vi.fn().mockRejectedValue(new Error('view not found'));
    const sdk = { instances: { list } } as unknown as CogniteClient;

    const result = await fetchNotificationsForAsset(sdk, 'cdf_cdm', 'pump-1');

    expect(result.notifications).toEqual([]);
    expect(result.warning).toMatch(/notification timeline skipped/i);
  });

  it('maps notification nodes to catalog refs with title and timestamps', async () => {
    const viewKey = getViewPropertyKey({
      type: 'view',
      space: NOTIFICATION_VIEW.space,
      externalId: NOTIFICATION_VIEW.externalId,
      version: NOTIFICATION_VIEW.version,
    });
    const list = vi.fn().mockResolvedValue({
      items: [
        {
          space: 'DMMNT-ALL-ALL-DMD',
          externalId: 'n-1',
          properties: {
            [NOTIFICATION_VIEW.space]: {
              [viewKey]: {
                title: 'Leak alarm',
                description: 'Seal leak',
                sourceCreatedTime: '2026-07-01T12:00:00Z',
              },
            },
          },
        },
      ],
    });
    const sdk = { instances: { list } } as unknown as CogniteClient;

    const result = await fetchNotificationsForAsset(sdk, 'cdf_cdm', 'pump-1');

    expect(result.notifications).toEqual([
      {
        space: 'DMMNT-ALL-ALL-DMD',
        externalId: 'n-1',
        name: 'Leak alarm',
        description: 'Seal leak',
        sourceCreatedTime: '2026-07-01T12:00:00Z',
      },
    ]);
  });

  it('schedules instances.list through cdfTaskRunner', async () => {
    const list = vi.fn().mockResolvedValue({ items: [] });
    const sdk = { instances: { list } } as unknown as CogniteClient;
    const schedule = vi.spyOn(cdfTaskRunner, 'schedule');

    await fetchNotificationsForAsset(sdk, 'cdf_cdm', 'pump-1');

    expect(schedule).toHaveBeenCalledTimes(1);
    expect(list).toHaveBeenCalledOnce();
  });

  it('builds containsAny filters for list-cardinality relations', () => {
    const filters = buildNotificationAssetRelationFilters(
      {
        space: NOTIFICATION_VIEW.space,
        assetRelations: [
          {
            property: 'assets',
            cardinality: 'list',
            refSource: 'primaryAsset',
          },
        ],
      },
      'Notification/0_0_15',
      { space: 'cdf_cdm', externalId: 'pump-1' },
    );

    expect(filters[0]).toEqual({
      containsAny: {
        property: [NOTIFICATION_VIEW.space, 'Notification/0_0_15', 'assets'],
        values: [{ space: 'cdf_cdm', externalId: 'pump-1' }],
      },
    });
  });

  it('builds OR filters for related-equipment relations from view config', () => {
    const viewKey = getViewPropertyKey({
      type: 'view',
      space: NOTIFICATION_VIEW.space,
      externalId: NOTIFICATION_VIEW.externalId,
      version: NOTIFICATION_VIEW.version,
    });
    const view = {
      space: NOTIFICATION_VIEW.space,
      assetRelations: [
        { property: 'asset', cardinality: 'single' as const, refSource: 'primaryAsset' as const },
        {
          property: 'equipment',
          cardinality: 'single' as const,
          refSource: 'relatedEquipment' as const,
        },
      ],
    };

    const filters = buildNotificationAssetRelationFilters(
      view,
      viewKey,
      { space: 'cdf_cdm', externalId: 'pump-1' },
      [{ space: 'cdf_cdm', externalId: 'eq-1' }],
    );

    expect(filters).toHaveLength(2);
    expect(filters).toEqual(
      expect.arrayContaining([
        {
          equals: {
            property: [NOTIFICATION_VIEW.space, viewKey, 'asset'],
            value: { space: 'cdf_cdm', externalId: 'pump-1' },
          },
        },
        {
          equals: {
            property: [NOTIFICATION_VIEW.space, viewKey, 'equipment'],
            value: { space: 'cdf_cdm', externalId: 'eq-1' },
          },
        },
      ]),
    );
  });
});
