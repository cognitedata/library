import { describe, expect, it } from 'vitest';

import { CdfQualityDashboardService } from './CdfQualityDashboardService';
import { QualityStreamReader } from './QualityStreamReader';
import type { PropertyBag } from './recordsClient';
import {
  FakeRecordsClient,
  RUN_NEW,
  RUN_OLD,
  aggregateRow,
  exclusionRow,
  extraLinkRow,
  exclusionRuleRow,
  runRow,
} from './testSupport';

const NOW = Date.parse('2026-10-12T07:00:00.000Z');
const OLD_TS = '2026-10-05T06:00:00.000Z';

function serviceWith(rows: readonly PropertyBag[]) {
  const reader = new QualityStreamReader(new FakeRecordsClient(rows), () => NOW);
  return new CdfQualityDashboardService({ reader, now: () => NOW });
}

// a run of one dimension: it is current for that dimension only
const MEASURED = [
  runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete', { scope: 'asset-hierarchy' }),
  aggregateRow({ metricId: 'hierarchyCompletionRate', dimensionId: 'asset-hierarchy', facilityId: 'north', tier: 1, eligible: 100, passing: 90 }),
];

describe('getExclusionRules and the configured metrics', () => {
  it('reports the rules of the run that measured the configured links apart from those of a later run of the dimensions', async () => {
    const result = await serviceWith([
      runRow('run-configured', OLD_TS, 'complete', { scope: 'configured' }),
      { ...extraLinkRow({ view: 'Pump', property: 'owner', eligible: 1, passing: 1 }), runId: 'run-configured', runTimestamp: OLD_TS },
      exclusionRuleRow({ label: 'Spare pumps', appliesTo: 'Pump', runId: 'run-configured', source: 'file' }),
      runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete', { scope: 'all' }),
    ]).getExclusionRules();

    expect(result.differs).toBe(true);
    const configured = result.groups.find((group) => group.configured);
    expect(configured?.dimensionIds).toEqual([]);
    expect(configured?.rules).toEqual([expect.objectContaining({ label: 'Spare pumps', source: 'file', excluded: null })]);
    expect(result.groups.find((group) => !group.configured)).toMatchObject({ rules: [] });
  });

  it('puts the configured metrics in the group of the run that measured them with the dimensions', async () => {
    const result = await serviceWith([
      runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete', { scope: 'all+configured' }),
      extraLinkRow({ view: 'Pump', property: 'owner', eligible: 1, passing: 1 }),
      exclusionRuleRow({ label: 'Test assets' }),
    ]).getExclusionRules();

    expect(result.differs).toBe(false);
    expect(result.groups).toHaveLength(1);
    expect(result.groups[0]?.configured).toBe(true);
    expect(result.groups[0]?.dimensionIds.length).toBeGreaterThan(1);
  });
});

describe('getExclusionRules', () => {
  it('has no rules for a run that wrote no rule rows, as every older run', async () => {
    expect(await serviceWith(MEASURED).getExclusionRules()).toEqual({ groups: [], differs: false, incomplete: false });
  });

  it('reports the rules of the run a dimension is current as of, with what each excluded', async () => {
    const result = await serviceWith([
      ...MEASURED,
      exclusionRuleRow({ label: 'Test assets' }),
      exclusionRuleRow({ label: 'Quiet', field: 'description' }),
      exclusionRuleRow({ label: 'Bad', status: 'skipped', code: 'field-not-found', reason: 'No field "nme"' }),
      exclusionRow('asset-hierarchy', 'rule:Test assets', 7),
      exclusionRow('time-series', 'rule:Test assets', 7),
    ]).getExclusionRules();

    expect(result.differs).toBe(false);
    expect(result.groups).toHaveLength(1);
    expect(result.groups[0]?.dimensionIds).toEqual(['asset-hierarchy']);
    expect(result.groups[0]?.rules).toEqual([
      expect.objectContaining({ label: 'Test assets', status: 'applied', excluded: 7, matchedNothing: false }),
      expect.objectContaining({ label: 'Quiet', status: 'applied', excluded: 0, matchedNothing: true }),
      expect.objectContaining({ label: 'Bad', status: 'skipped', reason: 'No field "nme"', excluded: null }),
    ]);
  });

  it('reports the rules of a run that measured only the configured metrics', async () => {
    const result = await serviceWith([
      runRow(RUN_OLD, OLD_TS),
      runRow(RUN_NEW, '2026-10-12T06:00:00.000Z', 'complete', { scope: 'configured' }),
      exclusionRuleRow({ label: 'Configured rule', runId: RUN_NEW }),
    ]).getExclusionRules();

    expect(result.groups.find((group) => group.configured === true)?.rules).toEqual([
      expect.objectContaining({ label: 'Configured rule', status: 'applied' }),
    ]);
  });

  it('says the rules are unknown, not none, when entities were excluded under a rule but no rule row has arrived', async () => {
    const result = await serviceWith([...MEASURED, exclusionRow('asset-hierarchy', 'rule:Test assets', 7)]).getExclusionRules();

    expect(result).toEqual({ groups: [], differs: false, incomplete: true });
  });

  it('does not read the rules of a run that a later full run replaced', async () => {
    const result = await serviceWith([
      runRow(RUN_OLD, OLD_TS),
      runRow(RUN_NEW, '2026-10-12T06:00:00.000Z'),
      exclusionRuleRow({ label: 'Old rule', runId: RUN_OLD }),
    ]).getExclusionRules();

    expect(result).toEqual({ groups: [], differs: false, incomplete: false });
  });

  it('says the rules differ when other dimensions are current as of an older run that used no rules', async () => {
    const result = await serviceWith([
      runRow(RUN_OLD, OLD_TS),
      aggregateRow({ runId: RUN_OLD, runTimestamp: OLD_TS, metricId: 'tsToAssetRate', dimensionId: 'time-series', facilityId: 'north', tier: 1, eligible: 10, passing: 5 }),
      ...MEASURED,
      exclusionRuleRow({ label: 'Test assets' }),
    ]).getExclusionRules();

    expect(result.differs).toBe(true);
    expect(result.groups).toHaveLength(2);
    expect(result.groups.find((group) => group.rules.length > 0)?.dimensionIds).toEqual(['asset-hierarchy']);
    expect(result.groups.find((group) => group.rules.length === 0)?.dimensionIds).toContain('time-series');
  });
});

describe('the exclusion buckets', () => {
  it('show a rule as a user exclusion of the dimension, labelled as written', async () => {
    const dimension = await serviceWith([
      ...MEASURED,
      exclusionRow('asset-hierarchy', 'rule:Test assets', 7),
      exclusionRow('time-series', 'rule:Test assets', 7),
    ]).getDimension('asset-hierarchy', {});

    expect(dimension.userExclusionSummary).toEqual([{ id: 'rule:Test assets', label: 'Test assets', count: 7 }]);
  });

  it('leave a rule out of the Overview, where its rows of several dimensions would be added up as one entity each time', async () => {
    const overview = await serviceWith([
      ...MEASURED,
      exclusionRow('asset-hierarchy', 'rule:Test assets', 7),
      exclusionRow('time-series', 'rule:Test assets', 7),
      exclusionRow('asset-hierarchy', 'user:file-extension', 4),
    ]).getOverview({});

    expect(overview.userExclusionSummary).toEqual([expect.objectContaining({ id: 'user-file-extension' })]);
  });

  it('are not changed by the rule rows themselves, or by a row kind this app does not know', async () => {
    const plain = await serviceWith(MEASURED).getOverview({});
    const withRows = await serviceWith([
      ...MEASURED,
      exclusionRuleRow({ label: 'Test assets' }),
      { rowKind: 'somethingNew', runId: RUN_NEW, exclusionCategory: 'rule:Test assets' },
    ]).getOverview({});

    expect(withRows).toEqual(plain);
  });
});
