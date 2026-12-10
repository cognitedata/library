import { describe, expect, it } from 'vitest';

import { buildExclusionBuckets, buildUserExclusionSummary } from './exclusionBuckets';
import { buildRuleGroups, type RunRules } from './exclusionRules';
import type { ExclusionRow, ExclusionRuleRow } from './metricRows';
import { parseExclusionRuleRow } from './metricRows';
import { exclusionRuleRow } from './testSupport';

describe(parseExclusionRuleRow.name, () => {
  it('reads an applied rule: its label, what it said and that it was applied', () => {
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'Test assets', value: ['a', 'b'], operator: 'in' }))).toEqual({
      label: 'Test assets',
      status: 'applied',
      code: null,
      reason: null,
      appliesTo: 'assets',
      kind: null,
      source: null,
      field: 'name',
      operator: 'in',
      value: 'a, b',
      valueKey: '["a","b"]',
    });
  });

  it('reads where a rule came from, and none when the row does not say or says something else', () => {
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'A', source: 'deployment' }))?.source).toBe('deployment');
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'A', source: 'file' }))?.source).toBe('file');
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'A' }))?.source).toBeNull();
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'A', source: 'somewhere' }))?.source).toBeNull();
  });

  it('reads a skipped rule with the reason it gives', () => {
    const row = parseExclusionRuleRow(
      exclusionRuleRow({ label: 'Bad', status: 'skipped', code: 'field-not-found', reason: 'No field "nme". Fields: name.' })
    );

    expect(row).toMatchObject({ status: 'skipped', code: 'field-not-found', reason: 'No field "nme". Fields: name.' });
  });

  it('keeps a rule whose definition is not readable, as a skipped rule without details', () => {
    const row = parseExclusionRuleRow({ rowKind: 'exclusionRule', exclusionCategory: 'rule:Odd', ruleDefinition: '{not json' });

    expect(row).toMatchObject({ label: 'Odd', status: 'skipped', appliesTo: null, field: null, operator: null });
  });

  it('reads the kind the function resolved the rule to, and none when it did not say', () => {
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'A', kind: 'timeSeries' }))?.kind).toBe('timeSeries');
    expect(parseExclusionRuleRow(exclusionRuleRow({ label: 'A' }))?.kind).toBeNull();
  });

  it('keeps a rule that has no label, as a skipped rule, so that it is not lost', () => {
    const row = parseExclusionRuleRow({
      rowKind: 'exclusionRule',
      ruleDefinition: JSON.stringify({ rule: { entry: 'text' }, status: 'skipped', code: 'malformed', reason: 'Not an object' }),
    });

    expect(row).toMatchObject({ label: '', status: 'skipped', code: 'malformed', reason: 'Not an object' });
  });

  it('reads the rule as the backend does: text trimmed, and the snake case name of appliesTo too', () => {
    const row = parseExclusionRuleRow({
      rowKind: 'exclusionRule',
      exclusionCategory: 'rule:A',
      ruleDefinition: JSON.stringify({
        rule: { label: 'A', applies_to: ' assets ', field: ' name', operator: 'isEmpty ' },
        status: 'applied',
      }),
    });

    expect(row).toMatchObject({ appliesTo: 'assets', field: 'name', operator: 'isEmpty' });
  });
});

const exclusion = (dimensionId: string, category: string, count: number): ExclusionRow => ({
  dimensionId,
  exclusionCategory: category,
  facilityId: null,
  divisionId: null,
  disciplineId: null,
  excludedCount: count,
});

function parsedRules(row: ExclusionRuleRow | null): ExclusionRuleRow[] {
  return row === null ? [] : [row];
}

function rule(label: string, overrides: Partial<ExclusionRuleRow> = {}): ExclusionRuleRow {
  return {
    label,
    status: 'applied',
    code: null,
    reason: null,
    appliesTo: 'assets',
    kind: null,
    source: null,
    field: 'name',
    operator: 'startsWith',
    value: 'TEST-',
    valueKey: '"TEST-"',
    ...overrides,
  };
}

describe('the exclusion buckets of rules', () => {
  it('turns a rule category into a user bucket labelled with the rule, as written', () => {
    const rows = [exclusion('asset-hierarchy', 'rule:Test assets', 5), exclusion('model-3d', 'rule:Test assets', 5)];

    expect(buildExclusionBuckets(rows)).toEqual([
      { kind: 'user-rule', labelKey: '', label: 'Test assets', source: 'user', count: 10 },
    ]);
  });

  it('keeps the built-in and the user buckets the backend writes as they were', () => {
    const rows = [
      exclusion('files', 'invalid-ocr', 1),
      exclusion('files', 'user:file-extension', 2),
      exclusion('equipment-asset', 'user:decommissioned', 3),
    ];

    expect(buildExclusionBuckets(rows).map((bucket) => bucket.kind)).toEqual([
      'invalid-ocr',
      'user-file-extension',
      'user-decommissioned-equipment',
    ]);
  });

  it('keeps the label as written, not reshaped like a category id', () => {
    expect(buildExclusionBuckets([exclusion('files', 'rule:Raw files - TEMP', 1)])[0]).toMatchObject({
      label: 'Raw files - TEMP',
    });
  });

  it('ignores a category that is only the prefix', () => {
    expect(buildExclusionBuckets([exclusion('files', 'rule:', 1)])).toEqual([]);
  });

  it('lists a rule in the user summary under its label', () => {
    expect(buildUserExclusionSummary([exclusion('files', 'rule:Big files', 4)])).toEqual([
      { id: 'rule:Big files', label: 'Big files', count: 4 },
    ]);
  });
});

describe(buildRuleGroups.name, () => {
  const run = (dimensions: RunRules['dimensions'], rules: ExclusionRuleRow[], exclusions: ExclusionRow[] = []): RunRules => ({
    dimensions,
    rules,
    exclusions,
  });

  it('is empty, and does not differ, when no run used rules', () => {
    expect(buildRuleGroups([run(['files'], [])])).toEqual({ groups: [], differs: false, incomplete: false });
    expect(buildRuleGroups([])).toEqual({ groups: [], differs: false, incomplete: false });
  });

  it('counts a rule by its rows in the dimension that counts its kind first', () => {
    const result = buildRuleGroups([
      run(
        ['asset-hierarchy', 'time-series', 'model-3d'],
        [rule('Test assets')],
        [
          exclusion('asset-hierarchy', 'rule:Test assets', 5),
          exclusion('time-series', 'rule:Test assets', 5),
          exclusion('model-3d', 'rule:Test assets', 5),
        ]
      ),
    ]);

    expect(result.groups[0]?.rules).toEqual([
      expect.objectContaining({ label: 'Test assets', excluded: 5, matchedNothing: false }),
    ]);
  });

  it('says which set of rules the configured metrics were measured under', () => {
    const result = buildRuleGroups([run(['files'], [rule('A')]), { ...run([], [rule('B')]), configured: true }]);

    expect(result.groups.map((group) => [group.dimensionIds, group.configured])).toEqual([
      [['files'], false],
      [[], true],
    ]);
    expect(result.differs).toBe(true);
  });

  it('puts the configured metrics in the group of a run that is current for dimensions too', () => {
    const result = buildRuleGroups([{ ...run(['files'], [rule('A')]), configured: true }]);

    expect(result.groups).toEqual([expect.objectContaining({ dimensionIds: ['files'], configured: true })]);
  });

  it('says where each rule came from', () => {
    const result = buildRuleGroups([
      run(['files'], [rule('From the deployment', { source: 'deployment' }), rule('From the file', { source: 'file' }), rule('Unknown')]),
    ]);

    expect(result.groups[0]?.rules.map((entry) => entry.source)).toEqual(['deployment', 'file', null]);
  });

  it('says matched nothing for an applied rule with a count of 0, and not for one that could not be counted', () => {
    const result = buildRuleGroups([
      run(
        ['asset-hierarchy'],
        [rule('Quiet'), rule('Files', { appliesTo: 'files' }), rule('Pump', { appliesTo: 'space:model:v1/Pump' })]
      ),
    ]);

    expect(result.groups[0]?.rules).toEqual([
      expect.objectContaining({ label: 'Quiet', excluded: 0, matchedNothing: true }),
      // the run is not current for the dimension that counts files, so its count is not known here
      expect.objectContaining({ label: 'Files', excluded: null, matchedNothing: false }),
      // a view of the config file is counted in no fixed dimension
      expect.objectContaining({ label: 'Pump', excluded: null, matchedNothing: false }),
    ]);
  });

  it('counts a rule written for a Core view of the file by the kind the function resolved it to', () => {
    const result = buildRuleGroups([
      run(
        ['time-series'],
        [rule('No unit', { appliesTo: 'cdf_cdm:CogniteCore:v1/CogniteTimeSeries', kind: 'timeSeries' })],
        [exclusion('time-series', 'rule:No unit', 9)]
      ),
    ]);

    expect(result.groups[0]?.rules[0]).toMatchObject({ excluded: 9, matchedNothing: false });
  });

  it('shows a skipped rule with its reason and no count', () => {
    const result = buildRuleGroups([
      run(['asset-hierarchy'], [rule('Bad', { status: 'skipped', code: 'field-not-found', reason: 'No field' })]),
    ]);

    expect(result.groups[0]?.rules[0]).toMatchObject({
      label: 'Bad',
      status: 'skipped',
      reason: 'No field',
      excluded: null,
      matchedNothing: false,
    });
  });

  it('does not mistake one list value for another: a list of two is not one text with a comma', () => {
    const a = parseExclusionRuleRow(exclusionRuleRow({ label: 'A', operator: 'in', value: ['a, b'] }));
    const b = parseExclusionRuleRow(exclusionRuleRow({ label: 'A', operator: 'in', value: ['a', 'b'] }));
    const result = buildRuleGroups([
      { dimensions: ['files'], rules: parsedRules(a), exclusions: [] },
      { dimensions: ['time-series'], rules: parsedRules(b), exclusions: [] },
    ]);

    expect(result.differs).toBe(true);
  });

  it('puts runs that used the same rules in one group, whatever their order and the rules they skipped', () => {
    const a = rule('A');
    const b = rule('B', { field: 'description' });
    const result = buildRuleGroups([
      run(['asset-hierarchy'], [a, b], [exclusion('asset-hierarchy', 'rule:A', 2)]),
      run(['files', 'time-series'], [b, a, rule('Skipped', { status: 'skipped', code: 'x', reason: 'y' })]),
    ]);

    expect(result.differs).toBe(false);
    expect(result.groups).toHaveLength(1);
    expect(result.groups[0]?.dimensionIds).toEqual(['asset-hierarchy', 'files', 'time-series']);
    expect(result.groups[0]?.rules.find((entry) => entry.label === 'A')?.excluded).toBe(2);
  });

  it('separates runs that used different rules, or a run with rules from one without', () => {
    const different = buildRuleGroups([
      run(['asset-hierarchy'], [rule('A')]),
      run(['files'], [rule('A', { value: 'OTHER-', valueKey: '"OTHER-"' })]),
    ]);
    const withNone = buildRuleGroups([run(['asset-hierarchy'], [rule('A')]), run(['files'], [])]);

    expect(different.differs).toBe(true);
    expect(different.groups.map((group) => group.dimensionIds)).toEqual([['asset-hierarchy'], ['files']]);
    expect(withNone).toMatchObject({ differs: true });
    expect(withNone.groups.map((group) => group.dimensionIds)).toEqual([['asset-hierarchy'], ['files']]);
  });
});


describe('rules of runs that the current figures come from', () => {
  const applied = (label: string): ExclusionRuleRow => ({
    label,
    status: 'applied',
    code: null,
    reason: null,
    appliesTo: 'assets',
    kind: null,
    field: 'name',
    operator: 'startsWith',
    value: 'TEST-',
    valueKey: '"TEST-"',
    source: null,
  });
  const excluded = (label: string): ExclusionRow => ({
    dimensionId: 'asset-hierarchy',
    exclusionCategory: `rule:${label}`,
    facilityId: null,
    divisionId: null,
    disciplineId: null,
    excludedCount: 3,
  });

  it('shows the rules of a run that is current only for the configured metrics', () => {
    const groups = buildRuleGroups([{ dimensions: [], configured: true, rules: [applied('Test')], exclusions: [] }]);

    expect(groups.groups).toHaveLength(1);
    expect(groups.groups[0]).toMatchObject({ dimensionIds: [], configured: true });
    expect(groups.groups[0]?.rules.map((rule) => rule.label)).toEqual(['Test']);
  });

  it('says the rules are unknown, not none, when a run excluded under a rule but has no rule rows', () => {
    const result = buildRuleGroups([{ dimensions: ['asset-hierarchy'], rules: [], exclusions: [excluded('Test')] }]);

    expect(result).toEqual({ groups: [], differs: false, incomplete: true });
  });

  it('keeps the rules of the other runs when one run has none yet, and does not call that a difference', () => {
    const result = buildRuleGroups([
      { dimensions: ['asset-hierarchy'], rules: [], exclusions: [excluded('Test')] },
      { dimensions: ['files'], rules: [applied('Test')], exclusions: [] },
    ]);

    expect(result.incomplete).toBe(true);
    expect(result.differs).toBe(false);
    expect(result.groups.map((group) => group.dimensionIds)).toEqual([['files']]);
  });

  it('is complete, with no rules, when a run excluded nothing under a rule', () => {
    expect(buildRuleGroups([{ dimensions: ['files'], rules: [], exclusions: [] }])).toEqual({
      groups: [],
      differs: false,
      incomplete: false,
    });
  });
});
