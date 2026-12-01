import { describe, expect, it, vi } from 'vitest';

import { EQUIPMENT_VIEW } from './cdfViews';
import { searchInstances } from './instancesSearch';

import { VIEWS } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

vi.mock('@/shared/utils/semaphore', () => ({
  cdfTaskRunner: {
    schedule: (fn: () => Promise<unknown>) => fn(),
  },
}));

describe(searchInstances.name, () => {
  it('strips app-only view metadata before calling instances.search', async () => {
    const search = vi.fn().mockResolvedValue({ items: [] });
    const sdk = { instances: { search } };

    await searchInstances(sdk as never, {
      view: EQUIPMENT_VIEW,
      query: 'pump',
      limit: 10,
    });

    expect(search).toHaveBeenCalledWith({
      view: VIEWS.equipment,
      query: 'pump',
      limit: 10,
    });
    expect(search.mock.calls[0]?.[0].view).not.toHaveProperty('entityLabel');
  });

  it('schedules instances.search through cdfTaskRunner', async () => {
    const search = vi.fn().mockResolvedValue({ items: [] });
    const sdk = { instances: { search } };
    const schedule = vi.spyOn(cdfTaskRunner, 'schedule');

    await searchInstances(sdk as never, {
      view: EQUIPMENT_VIEW,
      query: 'tank',
      limit: 5,
    });

    expect(schedule).toHaveBeenCalledTimes(1);
    expect(search).toHaveBeenCalledOnce();
  });
});
