import { describe, expect, it, vi } from 'vitest';

import { WORK_ORDER_VIEW } from '@/services/cdfViews';
import * as FetchInstanceDetailsModule from '@/services/fetchInstanceDetails';
import {
  fetchInstancePreviewDetails,
  previewViewForKind,
} from '@/services/fetchInstancePreviewDetails';

vi.mock('@/services/fetchInstanceDetails', async (importOriginal) => {
  const actual = await importOriginal<typeof FetchInstanceDetailsModule>();
  return {
    ...actual,
    fetchInstanceDetails: vi.fn(),
  };
});

const mockFetchInstanceDetails = vi.mocked(FetchInstanceDetailsModule.fetchInstanceDetails);

describe(previewViewForKind.name, () => {
  it('returns WORK_ORDER_VIEW for work orders', () => {
    expect(previewViewForKind('workOrder')).toBe(WORK_ORDER_VIEW);
    expect(previewViewForKind('workOrder').externalId).toBe('CogniteMaintenanceOrder');
  });
});

describe(fetchInstancePreviewDetails.name, () => {
  it('loads work order preview details through the work-order instance kind', async () => {
    mockFetchInstanceDetails.mockResolvedValue([
      {
        space: WORK_ORDER_VIEW.space,
        externalId: 'wo-1',
        name: 'PM02 inspection',
        description: 'Routine check',
        properties: { scheduledStartTime: '2026-07-15T08:00:00Z' },
      },
    ]);

    const result = await fetchInstancePreviewDetails(
      {} as never,
      { space: WORK_ORDER_VIEW.space, externalId: 'wo-1' },
      'workOrder',
    );

    expect(mockFetchInstanceDetails).toHaveBeenCalledWith(
      expect.anything(),
      [{ space: WORK_ORDER_VIEW.space, externalId: 'wo-1' }],
      'workOrder',
    );
    expect(result).toEqual({
      space: WORK_ORDER_VIEW.space,
      externalId: 'wo-1',
      name: 'PM02 inspection',
      description: 'Routine check',
      properties: { scheduledStartTime: '2026-07-15T08:00:00Z' },
    });
  });
});
