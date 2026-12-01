import { describe, expect, it } from 'vitest';

import { NOTIFICATION_VIEW } from './cdfViews';
import { mapNodeToStartingPointNotification } from './notificationMapper';
import { getViewPropertyKey } from './views';

import type { CdfListNode } from '@/services/cdfInstanceQuery';

const viewKey = getViewPropertyKey(NOTIFICATION_VIEW);

function notificationNode(properties: Record<string, unknown>): CdfListNode {
  return {
    space: NOTIFICATION_VIEW.space,
    externalId: 'notif-001',
    instanceType: 'node',
    properties: {
      [NOTIFICATION_VIEW.space]: {
        [viewKey]: properties,
      },
    },
  };
}

describe(mapNodeToStartingPointNotification.name, () => {
  it('maps name, description, due date, and linked asset ref', () => {
    const mapped = mapNodeToStartingPointNotification(
      notificationNode({
        name: 'High vibration',
        description: 'Compressor alarm',
        startTime: '2026-07-01T08:00:00Z',
        asset: { space: 'cdf_cdm', externalId: 'pump-1' },
      }),
    );

    expect(mapped).toEqual({
      space: NOTIFICATION_VIEW.space,
      externalId: 'notif-001',
      title: 'High vibration',
      description: 'Compressor alarm',
      dueDate: '2026-07-01',
      problemDescriptionLines: ['Start time: 2026-07-01'],
      assetRef: { space: 'cdf_cdm', externalId: 'pump-1' },
    });
  });

  it('falls back to externalId title when name and description are empty', () => {
    const mapped = mapNodeToStartingPointNotification(notificationNode({}));
    expect(mapped.title).toBe('notif-001');
    expect(mapped.description).toBe('notif-001');
  });
});
