import { beforeEach, describe, expect, it, vi } from 'vitest';

import {
  resolveRelatedAssetSourceRef,
  resolveSourceRefByIds,
  resolveSourceRefsBatch,
} from './resolveSourceRefInstance';

import * as fetchInstanceDetails from '@/services/fetchInstanceDetails';
import * as fetchRelatedInstanceDetails from '@/services/fetchRelatedInstanceDetails';
import type { ResolvedAsset } from '@/types/asset';

vi.mock('@/services/fetchInstanceDetails', () => ({
  fetchInstanceDetails: vi.fn(),
}));

vi.mock('@/services/fetchRelatedInstanceDetails', () => ({
  fetchRelatedInstancesWithView: vi.fn(),
}));

const mockClient = { project: 'test' } as never;

function resolvedAsset(space: string, externalId: string, name: string): ResolvedAsset {
  return {
    space,
    externalId,
    name,
    description: '',
    properties: {},
  };
}

describe('resolveSourceRefInstance', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('maps registry cdf-source-ref types via batched fetchInstanceDetails', async () => {
    vi.mocked(fetchInstanceDetails.fetchInstanceDetails).mockResolvedValue([
      {
        space: 'cdf_cdm',
        externalId: 'ts-1',
        name: 'Pressure',
        properties: {},
      },
    ]);

    const result = await resolveSourceRefByIds(mockClient, {
      type: 'timeseries',
      space: 'cdf_cdm',
      externalId: 'ts-1',
    });

    expect(result?.name).toBe('Pressure');
    expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledWith(
      mockClient,
      [{ space: 'cdf_cdm', externalId: 'ts-1' }],
      'timeSeries',
    );
  });

  it('returns null for asset refs from resolveSourceRefByIds', async () => {
    const result = await resolveSourceRefByIds(mockClient, {
      type: 'asset',
      space: 'cdf_cdm',
      externalId: 'pump-1',
    });

    expect(result).toBeNull();
    expect(fetchInstanceDetails.fetchInstanceDetails).not.toHaveBeenCalled();
  });

  it('returns null for registry refs from resolveRelatedAssetSourceRef', async () => {
    const result = await resolveRelatedAssetSourceRef(mockClient, {
      type: 'file',
      space: 'cdf_cdm',
      externalId: 'f-1',
    });

    expect(result).toBeNull();
    expect(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).not.toHaveBeenCalled();
  });

  it('resolveRelatedAssetSourceRef uses typed view first', async () => {
    vi.mocked(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).mockResolvedValue(
      new Map([['cdf_cdm:eq-1', resolvedAsset('cdf_cdm', 'eq-1', 'Compressor')]]),
    );

    const result = await resolveRelatedAssetSourceRef(mockClient, {
      type: 'equipment',
      space: 'cdf_cdm',
      externalId: 'eq-1',
    });

    expect(result?.resolvedType).toBe('equipment');
    expect(result?.ref.type).toBe('equipment');
    expect(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).toHaveBeenCalledTimes(1);
  });

  it('resolveRelatedAssetSourceRef falls back to alternate view', async () => {
    vi.mocked(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView)
      .mockResolvedValueOnce(new Map())
      .mockResolvedValueOnce(
        new Map([['cdf_cdm:eq-1', resolvedAsset('cdf_cdm', 'eq-1', 'Compressor')]]),
      );

    const result = await resolveRelatedAssetSourceRef(mockClient, {
      type: 'asset',
      space: 'cdf_cdm',
      externalId: 'eq-1',
    });

    expect(result?.resolvedType).toBe('equipment');
    expect(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).toHaveBeenCalledTimes(2);
  });

  it('resolveRelatedAssetSourceRef returns null when both views miss', async () => {
    vi.mocked(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).mockResolvedValue(
      new Map(),
    );

    const result = await resolveRelatedAssetSourceRef(mockClient, {
      type: 'equipment',
      space: 'cdf_cdm',
      externalId: 'missing',
    });

    expect(result).toBeNull();
    expect(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).toHaveBeenCalledTimes(2);
  });

  it('resolveSourceRefsBatch groups registry refs by instance kind', async () => {
    vi.mocked(fetchInstanceDetails.fetchInstanceDetails)
      .mockResolvedValueOnce([
        {
          space: 'cdf_cdm',
          externalId: 'ts-1',
          name: 'Pressure',
          properties: {},
        },
        {
          space: 'cdf_cdm',
          externalId: 'ts-2',
          name: 'Temperature',
          properties: {},
        },
      ])
      .mockResolvedValueOnce([
        {
          space: 'cdf_cdm',
          externalId: 'f-1',
          name: 'Manual',
          properties: {},
        },
      ]);

    const result = await resolveSourceRefsBatch(mockClient, [
      { type: 'timeseries', space: 'cdf_cdm', externalId: 'ts-1' },
      { type: 'file', space: 'cdf_cdm', externalId: 'f-1' },
      { type: 'timeseries', space: 'cdf_cdm', externalId: 'ts-2' },
    ]);

    expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledTimes(2);
    expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledWith(
      mockClient,
      [
        { space: 'cdf_cdm', externalId: 'ts-1' },
        { space: 'cdf_cdm', externalId: 'ts-2' },
      ],
      'timeSeries',
    );
    expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledWith(
      mockClient,
      [{ space: 'cdf_cdm', externalId: 'f-1' }],
      'file',
    );
    expect(result.registry.get('timeseries:cdf_cdm:ts-1')?.name).toBe('Pressure');
    expect(result.registry.get('file:cdf_cdm:f-1')?.name).toBe('Manual');
  });

  it('resolveSourceRefsBatch groups related asset refs by primary view', async () => {
    vi.mocked(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).mockImplementation(
      async (_client, refs, type) => {
        if (type !== 'equipment') return new Map();
        return new Map(
          refs.map((ref) => [
            `${ref.space}:${ref.externalId}`,
            resolvedAsset(ref.space, ref.externalId, ref.externalId),
          ]),
        );
      },
    );

    const result = await resolveSourceRefsBatch(mockClient, [
      { type: 'equipment', space: 'cdf_cdm', externalId: 'eq-1' },
      { type: 'equipment', space: 'cdf_cdm', externalId: 'eq-2' },
    ]);

    expect(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).toHaveBeenCalledTimes(1);
    expect(fetchRelatedInstanceDetails.fetchRelatedInstancesWithView).toHaveBeenCalledWith(
      mockClient,
      [
        { space: 'cdf_cdm', externalId: 'eq-1' },
        { space: 'cdf_cdm', externalId: 'eq-2' },
      ],
      'equipment',
    );
    expect(result.relatedAssets.get('equipment:cdf_cdm:eq-1')?.resolvedType).toBe('equipment');
    expect(result.relatedAssets.get('equipment:cdf_cdm:eq-2')?.resolvedType).toBe('equipment');
  });
});
