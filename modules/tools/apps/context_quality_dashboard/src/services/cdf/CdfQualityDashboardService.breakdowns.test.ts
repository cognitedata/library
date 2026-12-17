import { describe, expect, it } from 'vitest';

import { CdfQualityDashboardService } from './CdfQualityDashboardService';
import { QualityStreamReader } from './QualityStreamReader';
import { FakeRecordsClient, RUN_NEW, extraLinkRow, linkBreakdownRow, runRow } from './testSupport';

const NOW = Date.parse('2026-10-12T07:00:00.000Z');
const KEY = { modelId: 'cdf_cdm:CogniteCore:v1', view: 'CogniteTimeSeries', property: 'assets' };

function service(rows: readonly Readonly<Record<string, unknown>>[]): CdfQualityDashboardService {
  const all = [runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete'), ...rows];
  const reader = new QualityStreamReader(new FakeRecordsClient(all), () => NOW);
  return new CdfQualityDashboardService({ reader, now: () => NOW });
}

const counted = (facilityId: string) =>
  extraLinkRow({ view: 'CogniteTimeSeries', property: 'assets', facilityId, eligible: 10, passing: 5 });
const bucket = (label: string, order: number, eligible: number, passing: number, facilityId = 'north') =>
  linkBreakdownRow({ view: 'CogniteTimeSeries', property: 'assets', by: 'description', label, order, eligible, passing, facilityId });

describe('the breakdowns of a configured metric', () => {
  it('lists the buckets of each property in the order the run wrote them, with their coverage', async () => {
    const breakdowns = await service([
      counted('north'),
      bucket('(not set)', 2, 1, 1),
      bucket('North', 0, 4, 3),
      bucket('South', 1, 5, 1),
    ]).getConfiguredBreakdowns(KEY, {});

    expect(breakdowns).toHaveLength(1);
    expect(breakdowns[0]?.by).toBe('description');
    expect(breakdowns[0]?.buckets.map((b) => [b.label, b.linkedCount, b.totalCount, b.coveragePercent])).toEqual([
      ['North', 3, 4, 75],
      ['South', 1, 5, 20],
      ['(not set)', 1, 1, 100],
    ]);
  });

  it('adds up a bucket over the facilities, and follows the facility filter', async () => {
    const rows = [counted('north'), counted('south'), bucket('A', 0, 4, 2), bucket('A', 0, 6, 3, 'south')];

    const all = await service(rows).getConfiguredBreakdowns(KEY, {});
    const south = await service(rows).getConfiguredBreakdowns(KEY, { facilityId: 'south' });

    expect(all[0]?.buckets[0]).toMatchObject({ totalCount: 10, linkedCount: 5 });
    expect(south[0]?.buckets[0]).toMatchObject({ totalCount: 6, linkedCount: 3 });
  });

  it('is empty when the run wrote no breakdown for the metric', async () => {
    expect(await service([counted('north')]).getConfiguredBreakdowns(KEY, {})).toEqual([]);
  });
});
