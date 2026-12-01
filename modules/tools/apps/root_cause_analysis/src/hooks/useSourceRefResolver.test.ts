import { act, renderHook, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useSourceRefResolver } from './useSourceRefResolver';

import type * as ResolveSourceRefInstance from '@/services/resolveSourceRefInstance';

const mockAppend = vi.fn();

vi.mock('@/hooks/useNavigation', () => ({
  useNavigation: () => ({
    investigationEvidenceCache: {
      'session-1': {
        files: [],
        timeSeries: [],
        workOrders: [],
        notifications: [],
        assets: [],
      },
    },
    appendInvestigationEvidenceItem: mockAppend,
  }),
}));

vi.mock('@/services/resolveSourceRefInstance', async (importOriginal) => {
  const actual = await importOriginal<typeof ResolveSourceRefInstance>();
  return {
    ...actual,
    resolveSourceRefsBatch: vi.fn(),
  };
});

describe(useSourceRefResolver.name, () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('appends resolved registry refs to the investigation cache', async () => {
    const { resolveSourceRefsBatch } = await import('@/services/resolveSourceRefInstance');
    vi.mocked(resolveSourceRefsBatch).mockResolvedValue({
      registry: new Map([
        [
          'timeseries:cdf_cdm:ts-1',
          {
            space: 'cdf_cdm',
            externalId: 'ts-1',
            name: 'Pressure',
            properties: {},
          },
        ],
      ]),
      relatedAssets: new Map(),
    });

    const { result } = renderHook(() => useSourceRefResolver('session-1'));

    act(() => {
      result.current.ensureResolved({
        type: 'timeseries',
        space: 'cdf_cdm',
        externalId: 'ts-1',
      });
    });

    await waitFor(() => {
      expect(mockAppend).toHaveBeenCalledWith(
        'session-1',
        'timeSeries',
        expect.objectContaining({ externalId: 'ts-1', name: 'Pressure' }),
      );
    });
  });

  it('appends resolved asset refs to the assets bucket', async () => {
    const { resolveSourceRefsBatch } = await import('@/services/resolveSourceRefInstance');
    vi.mocked(resolveSourceRefsBatch).mockResolvedValue({
      registry: new Map(),
      relatedAssets: new Map([
        [
          'asset:cdf_cdm:eq-1',
          {
            resolvedType: 'equipment',
            ref: {
              space: 'cdf_cdm',
              externalId: 'eq-1',
              type: 'equipment',
              name: 'Compressor',
            },
          },
        ],
      ]),
    });

    const { result } = renderHook(() => useSourceRefResolver('session-1'));

    act(() => {
      result.current.ensureResolved({
        type: 'asset',
        space: 'cdf_cdm',
        externalId: 'eq-1',
      });
    });

    await waitFor(() => {
      expect(mockAppend).toHaveBeenCalledWith(
        'session-1',
        'assets',
        expect.objectContaining({ externalId: 'eq-1', type: 'equipment' }),
      );
    });
  });

  it('batches multiple ensureResolved calls into one CDF batch', async () => {
    const { resolveSourceRefsBatch } = await import('@/services/resolveSourceRefInstance');
    vi.mocked(resolveSourceRefsBatch).mockResolvedValue({
      registry: new Map([
        [
          'timeseries:cdf_cdm:ts-1',
          {
            space: 'cdf_cdm',
            externalId: 'ts-1',
            name: 'Pressure',
            properties: {},
          },
        ],
        [
          'file:cdf_cdm:f-1',
          {
            space: 'cdf_cdm',
            externalId: 'f-1',
            name: 'Manual',
            properties: {},
          },
        ],
      ]),
      relatedAssets: new Map(),
    });

    const { result } = renderHook(() => useSourceRefResolver('session-1'));

    act(() => {
      result.current.ensureResolved({
        type: 'timeseries',
        space: 'cdf_cdm',
        externalId: 'ts-1',
      });
      result.current.ensureResolved({
        type: 'file',
        space: 'cdf_cdm',
        externalId: 'f-1',
      });
    });

    await waitFor(() => {
      expect(resolveSourceRefsBatch).toHaveBeenCalledTimes(1);
      expect(resolveSourceRefsBatch).toHaveBeenCalledWith(
        { project: 'test-project' },
        [
          { type: 'timeseries', space: 'cdf_cdm', externalId: 'ts-1' },
          { type: 'file', space: 'cdf_cdm', externalId: 'f-1' },
        ],
      );
    });
    expect(mockAppend).toHaveBeenCalledTimes(2);
  });

  it('does not call CDF without a session key', async () => {
    const { resolveSourceRefsBatch } = await import('@/services/resolveSourceRefInstance');
    const { result } = renderHook(() => useSourceRefResolver(null));

    act(() => {
      result.current.ensureResolved({
        type: 'file',
        space: 'cdf_cdm',
        externalId: 'f-1',
      });
    });

    await waitFor(() => {
      expect(resolveSourceRefsBatch).not.toHaveBeenCalled();
    });
    expect(mockAppend).not.toHaveBeenCalled();
  });
});
