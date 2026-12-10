import { describe, expect, it } from 'vitest';

import { translate } from '../../i18n/messages';
import type { ExclusionRuleDto, ExclusionRulesDto } from '../../types';

import {
  backendMayNotSupportRules,
  describeRule,
  describeRuleResult,
  differingGroupsText,
  hasTimeSeriesRule,
  ruleName,
} from './exclusionRulesPresentation';

const t = (key: string) => translate(key, 'en');

function rule(overrides: Partial<ExclusionRuleDto> = {}): ExclusionRuleDto {
  return {
    label: 'Test assets',
    appliesTo: 'assets',
    field: 'name',
    operator: 'startsWith',
    value: 'TEST-',
    status: 'applied',
    reason: null,
    source: null,
    excluded: 5,
    matchedNothing: false,
    ...overrides,
  };
}

const dto = (rules: ExclusionRuleDto[], dimensionIds: ExclusionRulesDto['groups'][number]['dimensionIds'] = ['files']): ExclusionRulesDto => ({
  differs: false,
  groups: [{ dimensionIds, configured: false, rules }],
});

describe(describeRule.name, () => {
  it('names a rule that has no label', () => {
    expect(ruleName(rule({ label: '' }), t)).toBe('(unnamed rule)');
    expect(ruleName(rule(), t)).toBe('Test assets');
  });

  it('says what the rule does in the words of the file', () => {
    expect(describeRule(rule(), t)).toBe('assets: name startsWith "TEST-"');
  });

  it('leaves out the value of a rule that has none, and what a broken rule did not say', () => {
    expect(describeRule(rule({ operator: 'isEmpty', value: null, field: 'description' }), t)).toBe('assets: description isEmpty');
    expect(describeRule(rule({ appliesTo: null, field: null, operator: null, value: null }), t)).toBe('');
  });
});

describe(describeRuleResult.name, () => {
  it('gives the count of an applied rule', () => {
    expect(describeRuleResult(rule({ excluded: 1234 }), t)).toBe('1,234 excluded');
  });

  it('says a rule that excluded nothing matched nothing', () => {
    expect(describeRuleResult(rule({ excluded: 0, matchedNothing: true }), t)).toBe('Matched nothing');
  });

  it('says a skipped rule was skipped when no reason was given, without a dangling colon', () => {
    expect(describeRuleResult(rule({ status: 'skipped', reason: null, excluded: null }), t)).toBe('Skipped');
  });

  it('gives the reason of a skipped rule, and nothing for a count that is not known', () => {
    expect(describeRuleResult(rule({ status: 'skipped', reason: 'No field "nme"', excluded: null }), t)).toBe(
      'Skipped: No field "nme"'
    );
    expect(describeRuleResult(rule({ excluded: null }), t)).toBe('');
  });
});

describe(hasTimeSeriesRule.name, () => {
  it('is true when an applied rule is for time series', () => {
    expect(hasTimeSeriesRule(dto([rule({ appliesTo: 'timeSeries' })]))).toBe(true);
    expect(hasTimeSeriesRule(dto([rule()]))).toBe(false);
    expect(hasTimeSeriesRule(dto([rule({ appliesTo: 'timeSeries', status: 'skipped' })]))).toBe(false);
  });
});

describe(backendMayNotSupportRules.name, () => {
  it('is quiet when the rule rows of a run have not arrived yet: its rules are unknown, not none', () => {
    expect(backendMayNotSupportRules(2, { groups: [], differs: false, incomplete: true })).toBe(false);
  });

  it('is true when the last run was sent rules and the runs report no rule at all', () => {
    expect(backendMayNotSupportRules(2, { groups: [], differs: false })).toBe(true);
    expect(backendMayNotSupportRules(0, { groups: [], differs: false })).toBe(false);
    expect(backendMayNotSupportRules(2, dto([rule()]))).toBe(false);
  });
});

describe(differingGroupsText.name, () => {
  it('names the dimensions of each set of rules and how many rules it had', () => {
    const result: ExclusionRulesDto = {
      differs: true,
      groups: [
        { dimensionIds: ['asset-hierarchy'], configured: false, rules: [rule(), rule({ label: 'B' })] },
        { dimensionIds: ['time-series', 'files'], configured: false, rules: [] },
      ],
    };

    expect(differingGroupsText(result, t)).toBe('Asset Hierarchy: 2 rule(s); Time Series, Files: no rules');
  });

  it('names the configured metrics as a part of a set of rules, alone or with dimensions', () => {
    const alone: ExclusionRulesDto = {
      differs: true,
      groups: [
        { dimensionIds: ['files'], configured: false, rules: [] },
        { dimensionIds: [], configured: true, rules: [rule()] },
      ],
    };
    const together: ExclusionRulesDto = {
      differs: false,
      groups: [{ dimensionIds: ['files'], configured: true, rules: [rule()] }],
    };

    expect(differingGroupsText(alone, t)).toBe('Files: no rules; Configured metrics: 1 rule(s)');
    expect(differingGroupsText(together, t)).toBe('Files, Configured metrics: 1 rule(s)');
  });
});
