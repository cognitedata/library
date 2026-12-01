import { describe, expect, it, vi } from 'vitest';

import {
  dedupeNodesByRef,
  fetchNodeByExternalId,
  readViewNodeProperties,
  searchNodesByExternalIdPrefix,
  searchNodesByViewPropertyPrefix,
} from './cdfInstanceQuery';
import { NOTIFICATION_VIEW } from './cdfViews';
import { getViewPropertyKey } from './views';

import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

const notificationViewKey = getViewPropertyKey(NOTIFICATION_VIEW);

function listNode(overrides: {
  externalId: string;
  space?: string;
  properties?: Record<string, unknown>;
}) {
  return {
    externalId: overrides.externalId,
    space: overrides.space ?? NOTIFICATION_VIEW.space,
    instanceType: 'node' as const,
    properties: {
      [NOTIFICATION_VIEW.space]: {
        [notificationViewKey]: overrides.properties ?? {},
      },
    },
  };
}

describe(dedupeNodesByRef.name, () => {
  it('keeps first occurrence per space:externalId', () => {
    const nodes = [
      listNode({ externalId: 'a', properties: { name: 'first' } }),
      listNode({ externalId: 'a', properties: { name: 'second' } }),
      listNode({ externalId: 'b' }),
    ];

    expect(dedupeNodesByRef(nodes)).toHaveLength(2);
    expect(readViewNodeProperties(dedupeNodesByRef(nodes)[0], NOTIFICATION_VIEW).name).toBe(
      'first',
    );
  });
});

describe(searchNodesByExternalIdPrefix.name, () => {
  it('queries instances.list with externalId prefix filter', async () => {
    const list = vi.fn().mockResolvedValue({ items: [listNode({ externalId: 'NOTIF-1' })] });
    const client = { instances: { list } };

    const results = await searchNodesByExternalIdPrefix(
      client as never,
      NOTIFICATION_VIEW,
      'NOTIF',
      5,
    );

    expect(results).toHaveLength(1);
    expect(list).toHaveBeenCalledWith({
      instanceType: 'node',
      sources: [
        {
          source: {
            type: 'view',
            space: NOTIFICATION_VIEW.space,
            externalId: NOTIFICATION_VIEW.externalId,
            version: NOTIFICATION_VIEW.version,
          },
        },
      ],
      filter: { prefix: { property: ['node', 'externalId'], value: 'NOTIF' } },
      limit: 5,
    });
    expect(list.mock.calls[0]?.[0]?.sources?.[0]?.source).not.toHaveProperty('instanceKind');
    expect(list.mock.calls[0]?.[0]?.sources?.[0]?.source).not.toHaveProperty('intake');
    expect(list.mock.calls[0]?.[0]?.sources?.[0]?.source).not.toHaveProperty('canvas');
  });
});

describe(searchNodesByViewPropertyPrefix.name, () => {
  it('queries instances.list with view property prefix filter', async () => {
    const list = vi.fn().mockResolvedValue({ items: [] });
    const client = { instances: { list } };

    await searchNodesByViewPropertyPrefix(client as never, NOTIFICATION_VIEW, 'name', 'Pump', 10);

    expect(list).toHaveBeenCalledWith(
      expect.objectContaining({
        filter: {
          prefix: {
            property: [NOTIFICATION_VIEW.space, notificationViewKey, 'name'],
            value: 'Pump',
          },
        },
      }),
    );
  });
});

describe(fetchNodeByExternalId.name, () => {
  it('returns null when list is empty', async () => {
    const client = { instances: { list: vi.fn().mockResolvedValue({ items: [] }) } };
    await expect(
      fetchNodeByExternalId(client as never, NOTIFICATION_VIEW, 'missing'),
    ).resolves.toBeNull();
  });
});
