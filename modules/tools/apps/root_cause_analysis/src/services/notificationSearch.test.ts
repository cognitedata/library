import { describe, expect, it, vi } from 'vitest';

import {
  fetchNotificationByExternalId,
  searchNotificationsByPrefix,
} from './notificationSearch';

const mockFetchNode = vi.fn();
const mockSearchByExternalId = vi.fn();
const mockSearchByProperty = vi.fn();
const mockDedupe = vi.fn((nodes: unknown[]) => nodes);
const mockMap = vi.fn((node: { externalId: string }) => ({
  space: 'cdf_idm',
  externalId: node.externalId,
  title: node.externalId,
  description: node.externalId,
}));

vi.mock('@/services/cdfInstanceQuery', () => ({
  fetchNodeByExternalId: (...args: unknown[]) => mockFetchNode(...args),
  searchNodesByExternalIdPrefix: (...args: unknown[]) => mockSearchByExternalId(...args),
  searchNodesByViewPropertyPrefix: (...args: unknown[]) => mockSearchByProperty(...args),
  dedupeNodesByRef: (nodes: unknown[]) => mockDedupe(nodes),
}));

vi.mock('@/services/notificationMapper', () => ({
  mapNodeToStartingPointNotification: (node: { externalId: string }) => mockMap(node),
}));

describe(fetchNotificationByExternalId.name, () => {
  it('returns null when node is missing', async () => {
    mockFetchNode.mockResolvedValue(null);
    await expect(fetchNotificationByExternalId({} as never, 'missing')).resolves.toBeNull();
  });

  it('maps found node to starting point notification', async () => {
    mockFetchNode.mockResolvedValue({ externalId: 'n-1', instanceType: 'node' });
    await expect(fetchNotificationByExternalId({} as never, 'n-1')).resolves.toEqual({
      space: 'cdf_idm',
      externalId: 'n-1',
      title: 'n-1',
      description: 'n-1',
    });
  });
});

describe(searchNotificationsByPrefix.name, () => {
  it('merges externalId and name searches, dedupes, and limits results', async () => {
    mockSearchByExternalId.mockResolvedValue([
      { externalId: 'b', instanceType: 'node' },
      { externalId: 'a', instanceType: 'node' },
    ]);
    mockSearchByProperty.mockResolvedValue([{ externalId: 'a', instanceType: 'node' }]);

    const results = await searchNotificationsByPrefix({} as never, 'alarm', 2);

    expect(mockSearchByExternalId).toHaveBeenCalled();
    expect(mockSearchByProperty).toHaveBeenCalled();
    expect(mockDedupe).toHaveBeenCalled();
    expect(results).toHaveLength(2);
  });
});
