import { describe, expect, it } from 'vitest';

import { CdfQualityDashboardService } from './CdfQualityDashboardService';
import { QualityStreamReader } from './QualityStreamReader';
import { RECORDS_PAGE_LIMIT } from './recordsClient';
import { FakeRecordsClient, RUN_NEW, extraLinkRow, linkBreakdownRow, runRow } from './testSupport';

const NOW = Date.parse('2026-10-12T07:00:00.000Z');
const RUN_AT = Date.parse('2026-10-12T06:00:00.000Z');
const KEY = { modelId: 'cdf_cdm:CogniteCore:v1', view: 'CogniteTimeSeries', property: 'assets' };

type Row = Readonly<Record<string, unknown>>;

function service(rows: readonly Row[], client?: FakeRecordsClient): CdfQualityDashboardService {
  const all = [runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete'), ...rows];
  const reader = new QualityStreamReader(client ?? new FakeRecordsClient(all), () => NOW);
  return new CdfQualityDashboardService({ reader, now: () => NOW });
}

const counted = (facilityId: string) =>
  extraLinkRow({ view: 'CogniteTimeSeries', property: 'assets', facilityId, eligible: 10, passing: 5 });
const bucket = (
  label: string,
  id: string,
  eligible: number,
  passing: number,
  facilityId = 'north',
  extra: { by?: string; top?: number } = {}
) =>
  linkBreakdownRow({
    view: 'CogniteTimeSeries',
    property: 'assets',
    by: extra.by ?? 'description',
    label,
    id,
    eligible,
    passing,
    facilityId,
    ...(extra.top === undefined ? {} : { top: extra.top }),
  });
const text = (value: string, eligible: number, passing: number, facilityId = 'north', top?: number) =>
  bucket(value, `v:${value}`, eligible, passing, facilityId, top === undefined ? {} : { top });
const labels = async (rows: readonly Row[], filters = {}) =>
  ((await service(rows).getConfiguredBreakdowns(KEY, filters))[0]?.buckets ?? []).map((b) => b.label);

describe('the breakdowns of a configured metric', () => {
  it('lists the buckets of each property with their coverage: the biggest values first, "(not set)" last', async () => {
    const breakdowns = await service([
      counted('north'),
      bucket('(not set)', 's:notset', 1, 1),
      text('North', 4, 3),
      text('South', 5, 1),
    ]).getConfiguredBreakdowns(KEY, {});

    expect(breakdowns).toHaveLength(1);
    expect(breakdowns[0]?.by).toBe('description');
    expect(breakdowns[0]?.buckets.map((b) => [b.label, b.linkedCount, b.totalCount, b.coveragePercent])).toEqual([
      ['South', 1, 5, 20],
      ['North', 3, 4, 75],
      ['(not set)', 1, 1, 100],
    ]);
  });

  it('adds up a bucket over the facilities, and follows the facility filter', async () => {
    const rows = [counted('north'), counted('south'), text('A', 4, 2), text('A', 6, 3, 'south')];

    const all = await service(rows).getConfiguredBreakdowns(KEY, {});
    const south = await service(rows).getConfiguredBreakdowns(KEY, { facilityId: 'south' });

    expect(all[0]?.buckets[0]).toMatchObject({ totalCount: 10, linkedCount: 5 });
    expect(south[0]?.buckets[0]).toMatchObject({ totalCount: 6, linkedCount: 3 });
  });

  it('adds up the batches of a facility before it keeps the biggest values', async () => {
    // top 1; one batch has A=5, B=4 and the other A=3, B=6: B is the biggest of the facility (10 against 8)
    const rows = [
      counted('north'),
      text('A', 5, 5, 'north', 1),
      text('B', 4, 4, 'north', 1),
      text('A', 3, 3, 'north', 1),
      text('B', 6, 6, 'north', 1),
    ];

    const buckets = (await service(rows).getConfiguredBreakdowns(KEY, {}))[0]?.buckets ?? [];

    expect(buckets.map((b) => [b.label, b.totalCount])).toEqual([
      ['B', 10],
      ['Other', 8],
    ]);
  });

  it('keeps the biggest values of the slice that is shown, not those of the whole run', async () => {
    const rows = [
      counted('north'),
      counted('south'),
      text('A', 9, 9, 'north', 1),
      text('B', 1, 1, 'north', 1),
      text('B', 5, 5, 'south', 1),
    ];

    expect(await labels(rows)).toEqual(['A', 'Other']);
    expect(await labels(rows, { facilityId: 'south' })).toEqual(['B']);
  });

  it('keeps a real value called "Other" or "(not set)" apart from the groups of the same names', async () => {
    const rows = [
      counted('north'),
      text('Other', 6, 6, 'north', 1),
      text('B', 3, 3, 'north', 1),
      text('C', 2, 2, 'north', 1),
      text('(not set)', 1, 1, 'north', 1),
      bucket('(not set)', 's:notset', 4, 4),
    ];

    const buckets = (await service(rows).getConfiguredBreakdowns(KEY, {}))[0]?.buckets ?? [];

    expect(buckets.map((b) => [b.id, b.label, b.totalCount])).toEqual([
      ['v:Other', 'Other (value)', 6],
      ['s:other', 'Other', 6],
      ['s:notset', '(not set)', 4],
    ]);
    expect(buckets.reduce((sum, b) => sum + b.totalCount, 0)).toBe(16);
  });

  it('orders ranges by their place in the boundaries even when a facility has only some of them', async () => {
    const rows = [
      counted('north'),
      counted('south'),
      counted('east'),
      bucket('(not set)', 's:notset', 2, 2, 'north', { by: 'size' }),
      bucket('≥ 100', 'r:002', 3, 3, 'south', { by: 'size' }),
      bucket('< 10', 'r:000', 4, 1, 'east', { by: 'size' }),
      bucket('10 to < 100', 'r:001', 5, 5, 'east', { by: 'size' }),
    ];

    const buckets = (await service(rows).getConfiguredBreakdowns(KEY, {}))[0]?.buckets ?? [];

    expect(buckets.map((b) => b.label)).toEqual(['< 10', '10 to < 100', '≥ 100', '(not set)']);
  });

  it('is empty when the run wrote no breakdown for the metric', async () => {
    expect(await service([counted('north')]).getConfiguredBreakdowns(KEY, {})).toEqual([]);
  });

  describe('a run with more breakdown rows than a page of the stream', () => {
    const facilities = Array.from({ length: 50 }, (_, i) => `facility-${i}`);
    const full = (): Row[] => [
      ...facilities.map(counted),
      ...facilities.flatMap((facilityId) =>
        Array.from({ length: 20 }, (_, i) => text(`value-${i}`, 2, 1, facilityId, 100))
      ),
    ];

    it('reads a full page of rows by facility instead of failing, whatever the facility filter is', async () => {
      const rows = full();
      const client = new FakeRecordsClient(
        [runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete'), ...rows],
        RECORDS_PAGE_LIMIT
      );
      expect(rows.filter((row) => row.rowKind === 'linkBreakdown')).toHaveLength(RECORDS_PAGE_LIMIT);

      const all = await service(rows, client).getConfiguredBreakdowns(KEY, {});
      const one = await service(rows, client).getConfiguredBreakdowns(KEY, { facilityId: 'facility-7' });

      expect(all[0]?.buckets).toHaveLength(20);
      expect(all[0]?.buckets[0]).toMatchObject({ totalCount: 100, linkedCount: 50 });
      expect(one[0]?.buckets[0]).toMatchObject({ totalCount: 2, linkedCount: 1 });
    });

    it('reads a facility whose own rows fill a page by the time they were written', async () => {
      const batches = 60;
      const rows = [
        counted('north'),
        ...Array.from({ length: batches }, () => Array.from({ length: 20 }, (_, i) => text(`value-${i}`, 1, 1, 'north', 100))).flat(),
      ];
      const stamped = [runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete'), ...rows];
      const client = new FakeRecordsClient(stamped, RECORDS_PAGE_LIMIT, (_row, index) => RUN_AT + index * 100);

      const breakdowns = await service(rows, client).getConfiguredBreakdowns(KEY, {});

      expect(breakdowns[0]?.buckets).toHaveLength(20);
      expect(breakdowns[0]?.buckets.every((b) => b.totalCount === batches)).toBe(true);
    });
  });
});
