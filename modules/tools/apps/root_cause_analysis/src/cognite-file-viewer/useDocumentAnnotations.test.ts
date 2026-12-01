import type { EdgeDefinition } from '@cognite/sdk';
import { renderHook, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import {
  clearAnnotationCache,
  useDocumentAnnotations,
} from './useDocumentAnnotations';

import { cdfTaskRunner } from '@/shared/utils/semaphore';


const query = vi.fn();
const client = {
  project: 'test-project',
  instances: { query },
};

beforeEach(() => {
  clearAnnotationCache();
  query.mockReset();
});

describe(useDocumentAnnotations.name, () => {
  it('schedules the annotation query through cdfTaskRunner', async () => {
    const edge: EdgeDefinition = {
      instanceType: 'edge',
      space: 'cdf_cdm',
      externalId: 'annotation-1',
      version: 1,
      createdTime: 0,
      lastUpdatedTime: 0,
      type: { space: 'cdf_cdm', externalId: 'diagrams.AssetLink' },
      startNode: { space: 'cdf_cdm', externalId: 'file-1' },
      endNode: { space: 'cdf_cdm', externalId: 'asset-1' },
      properties: {
        cdf_cdm: {
          'CogniteDiagramAnnotation/v1': {
            status: 'Approved',
            startNodeText: 'PUMP-001',
            startNodeXMin: 0.1,
            startNodeXMax: 0.4,
            startNodeYMin: 0.2,
            startNodeYMax: 0.6,
            startNodePageNumber: 2,
          },
        },
      },
    };
    query.mockResolvedValue({
      items: { annotations: [edge] },
    });
    const schedule = vi.spyOn(cdfTaskRunner, 'schedule');

    const { result } = renderHook(() =>
      useDocumentAnnotations(
        client,
        { space: 'cdf_cdm', externalId: 'file-1' },
        2,
      ),
    );

    await waitFor(() => expect(result.current.annotations).toHaveLength(1));

    expect(schedule).toHaveBeenCalledOnce();
    expect(result.current.annotations[0]).toMatchObject({
      id: 'cdf_cdm:file-1-cdf_cdm-annotation-1',
      x: 0.1,
      y: 0.2,
      page: 2,
      resourceType: 'asset',
      linkedResource: { space: 'cdf_cdm', externalId: 'asset-1' },
      text: 'PUMP-001',
      annotationType: 'diagrams.AssetLink',
    });
    expect(result.current.annotations[0]?.width).toBeCloseTo(0.3);
    expect(result.current.annotations[0]?.height).toBeCloseTo(0.4);
  });
});
