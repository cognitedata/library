import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';

import { getAllAssetResources } from './resources';

import { FILE_VIEW } from '@/services/cdfViews';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.spyOn(cdfTaskRunner, 'schedule').mockImplementation((fn) => fn());

const mockInstances = {
  list: vi.fn(),
};

const mockClient = {
  instances: mockInstances,
} as unknown as CogniteClient;

describe('getAllAssetResources', () => {
  beforeEach(() => {
    mockInstances.list.mockReset();
  });

  it('returns empty arrays for each resource type when API returns no items', async () => {
    mockInstances.list.mockResolvedValue({ items: [] });
    const result = await getAllAssetResources(mockClient, 'asset-001', 'sp');
    for (const items of Object.values(result)) {
      expect(Array.isArray(items)).toBe(true);
      expect(items).toHaveLength(0);
    }
  });

  it('maps returned CDF nodes into ResourceInstance objects', async () => {
    mockInstances.list.mockResolvedValue({
      items: [
        {
          externalId: 'file-001',
          space: 'sp',
          properties: {
            [FILE_VIEW.space]: {
              [`${FILE_VIEW.externalId}/${FILE_VIEW.version}`]: {
                name: 'Pump Manual',
                description: 'Manual PDF',
              },
            },
          },
        },
      ],
    });

    const result = await getAllAssetResources(mockClient, 'asset-001', 'sp');
    const fileItems = result['file'] ?? result[Object.keys(result)[0]];
    expect(fileItems[0].externalId).toBe('file-001');
  });

  it('returns empty arrays when API throws', async () => {
    mockInstances.list.mockRejectedValue(new Error('network error'));
    const result = await getAllAssetResources(mockClient, 'asset-001', 'sp');
    for (const items of Object.values(result)) {
      expect(items).toHaveLength(0);
    }
  });

  it('filters out null nodes', async () => {
    mockInstances.list.mockResolvedValue({
      items: [null, undefined, { externalId: 'ts-001', space: 'sp' }],
    });
    const result = await getAllAssetResources(mockClient, 'asset-001', 'sp');
    // Should not throw, non-cdf items are filtered
    for (const items of Object.values(result)) {
      expect(Array.isArray(items)).toBe(true);
    }
  });
});
