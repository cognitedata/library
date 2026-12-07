import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { translate } from '../../i18n/messages';
import { renderOverview } from '../../test/renderOverview';
import type { ExclusionRuleDto, ExclusionRulesDto } from '../../types';

import { ExclusionRulesNote, ExclusionRulesPanel } from './ExclusionRulesPanel';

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

const ONE_GROUP = (rules: ExclusionRuleDto[]): ExclusionRulesDto => ({
  differs: false,
  groups: [{ dimensionIds: ['asset-hierarchy'], configured: false, rules }],
});

describe(ExclusionRulesPanel.name, () => {
  it('lists each rule with what it did: the count, matched nothing, or why it was skipped', () => {
    renderOverview(
      <ExclusionRulesPanel
        rules={ONE_GROUP([
          rule(),
          rule({ label: 'Quiet', excluded: 0, matchedNothing: true }),
          rule({ label: 'Bad', status: 'skipped', reason: 'No field "nme"', excluded: null }),
        ])}
        sentRuleCount={0}
        t={t}
      />
    );

    expect(screen.getByText('Test assets')).toBeInTheDocument();
    expect(screen.getByText('5 excluded')).toBeInTheDocument();
    expect(screen.getByText('Matched nothing')).toBeInTheDocument();
    expect(screen.getByText('Skipped: No field "nme"')).toBeInTheDocument();
  });

  it('lists nothing under a set of rules that is empty, and says the dimensions had none', () => {
    renderOverview(
      <ExclusionRulesPanel
        rules={{
          differs: true,
          groups: [
            { dimensionIds: ['asset-hierarchy'], configured: false, rules: [rule()] },
            { dimensionIds: ['files'], configured: false, rules: [] },
          ],
        }}
        sentRuleCount={0}
        t={t}
      />
    );

    expect(screen.getAllByRole('list')).toHaveLength(1);
    expect(screen.getAllByText('no rules').length).toBeGreaterThan(0);
  });

  it('says so when no run used a rule', () => {
    renderOverview(<ExclusionRulesPanel rules={{ groups: [], differs: false }} sentRuleCount={0} t={t} />);

    expect(screen.getByText('No exclusion rules were used by the latest runs.')).toBeInTheDocument();
    expect(screen.queryByTestId('exclusion-rules-backend-flag')).not.toBeInTheDocument();
  });

  it('flags a file with rules when the runs report none, as an older backend would', () => {
    renderOverview(<ExclusionRulesPanel rules={{ groups: [], differs: false }} sentRuleCount={2} t={t} />);

    expect(screen.getByTestId('exclusion-rules-backend-flag')).toBeInTheDocument();
  });

  it('reminds that an excluded time series still counts as an asset having a time series', () => {
    const { rerender } = renderOverview(
      <ExclusionRulesPanel rules={ONE_GROUP([rule({ appliesTo: 'timeSeries' })])} sentRuleCount={0} t={t} />
    );

    expect(screen.getByTestId('exclusion-rules-ts-hint')).toBeInTheDocument();

    rerender(<ExclusionRulesPanel rules={ONE_GROUP([rule()])} sentRuleCount={0} t={t} />);

    expect(screen.queryByTestId('exclusion-rules-ts-hint')).not.toBeInTheDocument();
  });

  it('shows each set of rules with the dimensions it was used for when the runs differ', () => {
    renderOverview(
      <ExclusionRulesPanel
        rules={{
          differs: true,
          groups: [
            { dimensionIds: ['asset-hierarchy'], configured: false, rules: [rule()] },
            { dimensionIds: ['files'], configured: false, rules: [] },
          ],
        }}
        sentRuleCount={0}
        t={t}
      />
    );

    expect(screen.getByText('Used for: Asset Hierarchy')).toBeInTheDocument();
    expect(screen.getByText('Used for: Files')).toBeInTheDocument();
    expect(screen.getAllByTestId('exclusion-rules-group')).toHaveLength(2);
  });
});

describe('the rules of the configured metrics', () => {
  it('shows them as a set of their own, with the dimensions they were not used for left to the other set', () => {
    renderOverview(
      <ExclusionRulesPanel
        rules={{
          differs: true,
          groups: [
            { dimensionIds: ['files'], configured: false, rules: [] },
            { dimensionIds: [], configured: true, rules: [rule({ label: 'Spare pumps' })] },
          ],
        }}
        fileRuleCount={0}
        t={t}
      />
    );

    expect(screen.getByText('Used for: Configured metrics')).toBeInTheDocument();
    expect(screen.getByText('Spare pumps')).toBeInTheDocument();
    expect(screen.queryByText('No exclusion rules were used by the latest runs.')).not.toBeInTheDocument();
  });
});

describe(ExclusionRulesNote.name, () => {
  it('says in one line that dimensions were measured under different rules, and which', () => {
    renderOverview(
      <ExclusionRulesNote
        rules={{
          differs: true,
          groups: [
            { dimensionIds: ['asset-hierarchy'], configured: false, rules: [rule()] },
            { dimensionIds: ['files'], configured: false, rules: [] },
          ],
        }}
        t={t}
      />
    );

    expect(screen.getByTestId('exclusion-rules-note')).toHaveTextContent('Asset Hierarchy: 1 rule(s); Files: no rules');
  });

  it('shows nothing when the rules do not differ', () => {
    renderOverview(<ExclusionRulesNote rules={ONE_GROUP([rule()])} t={t} />);

    expect(screen.queryByTestId('exclusion-rules-note')).not.toBeInTheDocument();
  });
});
