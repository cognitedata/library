import { describe, expect, it } from 'vitest';

import { CdfQualityDashboardService } from './CdfQualityDashboardService';
import { QualityStreamReader } from './QualityStreamReader';
import { FakeRecordsClient, extraLinkRow, runRow } from './testSupport';

const NOW = Date.parse('2026-11-05T10:00:00.000Z');
const FULL = 'run-config-all';
const FULL_AT = '2026-11-04T06:00:00.000Z';
const ONE = 'run-config-one';
const ONE_AT = '2026-11-05T07:47:26.000Z';
const CORE = 'cdf_cdm:CogniteCore:v1';

describe('when each configured link was last measured', () => {
  it('gives each link the time of the run that measured it last, so a run of one link leaves the others on their run', async () => {
    const links = await service([
      runRow(FULL, FULL_AT, 'complete', { scope: 'all+configured' }),
      runRow(ONE, ONE_AT, 'complete', { scope: 'configured' }),
      inRun(FULL, FULL_AT, extraLinkRow({ view: 'CogniteAsset', property: 'type', eligible: 100, passing: 80 })),
      inRun(FULL, FULL_AT, extraLinkRow({ view: 'CogniteAsset', property: 'assetClass', eligible: 100, passing: 60 })),
      inRun(FULL, FULL_AT, extraLinkRow({ view: 'CogniteEquipment', property: 'equipmentType', eligible: 40, passing: 30 })),
      inRun(ONE, ONE_AT, extraLinkRow({ view: 'CogniteAsset', property: 'type', eligible: 110, passing: 105 })),
    ]).getConfiguredLinkRuns();

    expect(links).toEqual([
      { model: CORE, view: 'CogniteAsset', property: 'assetClass', measuredAt: FULL_AT },
      { model: CORE, view: 'CogniteAsset', property: 'type', measuredAt: ONE_AT },
      { model: CORE, view: 'CogniteEquipment', property: 'equipmentType', measuredAt: FULL_AT },
    ]);
  });

  it('lists a link once, however many facilities counted it', async () => {
    const links = await service([
      runRow(FULL, FULL_AT, 'complete', { scope: 'configured' }),
      inRun(FULL, FULL_AT, extraLinkRow({ view: 'CogniteAsset', property: 'type', facilityId: 'north', eligible: 1, passing: 1 })),
      inRun(FULL, FULL_AT, extraLinkRow({ view: 'CogniteAsset', property: 'type', facilityId: 'south', eligible: 1, passing: 1 })),
    ]).getConfiguredLinkRuns();

    expect(links).toHaveLength(1);
  });

  it('is empty when no run measured a configured link, and when no run has completed', async () => {
    await expect(service([runRow(FULL, FULL_AT, 'complete', { scope: 'all' })]).getConfiguredLinkRuns()).resolves.toEqual([]);
    await expect(service([]).getConfiguredLinkRuns()).resolves.toEqual([]);
  });
});

function service(rows: readonly Readonly<Record<string, unknown>>[]): CdfQualityDashboardService {
  const reader = new QualityStreamReader(new FakeRecordsClient(rows), () => NOW);
  return new CdfQualityDashboardService({ reader, now: () => NOW });
}

function inRun<Row extends Readonly<Record<string, unknown>>>(runId: string, runTimestamp: string, row: Row) {
  return { ...row, runId, runTimestamp };
}
