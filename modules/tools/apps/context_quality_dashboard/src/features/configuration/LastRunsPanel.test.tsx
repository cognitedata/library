import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it } from 'vitest';

import { LanguageProvider } from '../../i18n/LanguageProvider';
import type { ConfiguredLinkRunDto, DimensionId, ExclusionRuleDto, ExclusionRulesDto } from '../../types';
import { formatLastSuccessfulRun } from '../shell/formatLastSuccessfulRun';

import { LastRunsPanel } from './LastRunsPanel';
import { LastRunsViewModelContext } from './useLastRunsViewModel';

const NEW = '2026-12-02T04:00:00.000Z';
const OLD = '2026-11-20T09:30:00.000Z';
const CORE = 'cdf_cdm:CogniteCore:v1';
const shown = (iso: string) => formatLastSuccessfulRun(iso, 'en-GB');

describe(LastRunsPanel.name, () => {
  beforeEach(() => {
    localStorage.setItem('context-quality-dashboard.language', 'en');
  });

  it('says when each default dimension was last measured, and which have not been', () => {
    renderPanel({ dimensionRuns: { files: NEW } });

    expect(screen.getByTestId('last-run-dimension-files')).toHaveTextContent(shown(NEW));
    expect(screen.getByTestId('last-run-dimension-maintenance')).toHaveTextContent('Not measured yet');
  });

  it('lists the links of the newest configured run by view, each with when it was measured', () => {
    renderPanel({ links: [link('CogniteAsset', 'type', NEW), link('CogniteAsset', 'assetClass', NEW)] });

    const block = screen.getByTestId(`last-run-view-${CORE}/CogniteAsset`);
    expect(block).toHaveTextContent('CogniteAsset');
    expect(block).toHaveTextContent('assetClass');
    expect(block).toHaveTextContent('type');
    expect(block).toHaveTextContent(shown(NEW));
    expect(screen.getByTestId('last-runs-configured')).toHaveTextContent(`Latest configured run: ${shown(NEW)}`);
  });

  it('lists the links of an earlier run apart, collapsed, with their dates and a note that nothing was removed', async () => {
    const user = userEvent.setup();
    renderPanel({ links: [link('CogniteAsset', 'type', NEW), link('CogniteEquipment', 'equipmentType', OLD)] });

    const older = screen.getByTestId('last-runs-older');
    expect(within(older).getByText('Not in the latest configured run (1)')).toBeInTheDocument();
    expect(older).not.toHaveAttribute('open');

    await user.click(within(older).getByText('Not in the latest configured run (1)'));

    expect(older).toHaveAttribute('open');
    expect(older).toHaveTextContent('equipmentType');
    expect(older).toHaveTextContent(shown(OLD));
    expect(older).toHaveTextContent('A run of some links leaves the others out on purpose');
  });

  it('shows no list of earlier links when every link is from the newest run', () => {
    renderPanel({ links: [link('CogniteAsset', 'type', NEW)] });

    expect(screen.queryByTestId('last-runs-older')).toBeNull();
  });

  it('says so when no configured metric has been measured', () => {
    renderPanel({ links: [] });

    expect(screen.getByTestId('last-runs-configured')).toHaveTextContent('No configured metrics have been measured yet.');
  });

  it('says under which rules each result was measured: how many, and where they came from', () => {
    renderPanel({
      dimensionRuns: { files: NEW, maintenance: NEW },
      links: [link('CogniteAsset', 'type', NEW)],
      rules: {
        differs: true,
        groups: [
          { dimensionIds: ['files'], configured: false, rules: [dtoRule('A', 'deployment'), dtoRule('B', 'file')] },
          { dimensionIds: ['maintenance'], configured: false, rules: [] },
          { dimensionIds: [], configured: true, rules: [dtoRule('A', 'deployment')] },
        ],
      },
    });

    expect(screen.getByTestId('last-run-dimension-files')).toHaveTextContent('2 applied (1 from the deployment, 1 from the file)');
    expect(screen.getByTestId('last-run-dimension-maintenance')).toHaveTextContent('No rules');
    expect(screen.getByTestId('last-runs-configured')).toHaveTextContent('1 applied (1 from the deployment)');
  });

  it('says nothing about rules for a dimension that was not measured', () => {
    renderPanel({ dimensionRuns: {} });

    expect(screen.getByTestId('last-run-dimension-files')).not.toHaveTextContent('No rules');
  });

  it('says that the daily run measures the default metrics only', () => {
    renderPanel({});

    expect(screen.getByTestId('last-runs-daily')).toHaveTextContent('The daily run measures the default metrics only');
  });
});

describe('LastRunsPanel while the results are read', () => {
  it('shows a placeholder, not "not measured", until they are read', () => {
    renderPanel({ readState: { isLoading: true, isError: false } });

    expect(screen.getByTestId('last-runs-loading')).toBeInTheDocument();
    expect(screen.queryByText('Not measured')).not.toBeInTheDocument();
    expect(screen.queryByTestId('last-runs-configured')).not.toBeInTheDocument();
  });

  it('says they could not be read, instead of showing them as never measured', () => {
    renderPanel({ readState: { isLoading: false, isError: true } });

    expect(screen.getByTestId('last-runs-error')).toBeInTheDocument();
    expect(screen.queryByText('Not measured')).not.toBeInTheDocument();
  });
});

type Options = {
  readState?: { isLoading: boolean; isError: boolean };
  dimensionRuns?: Partial<Record<DimensionId, string>>;
  links?: readonly ConfiguredLinkRunDto[];
  rules?: ExclusionRulesDto;
};

function renderPanel({ dimensionRuns, links = [], rules, readState = { isLoading: false, isError: false } }: Options) {
  const deps = {
    useDimensionRuns: () => dimensionRuns,
    useLinkRuns: () => links,
    useRules: () => rules,
    useReadState: () => readState,
  };
  return render(
    <LanguageProvider>
      <LastRunsViewModelContext.Provider value={deps}>
        <LastRunsPanel />
      </LastRunsViewModelContext.Provider>
    </LanguageProvider>
  );
}

function dtoRule(label: string, source: ExclusionRuleDto['source']): ExclusionRuleDto {
  return {
    label,
    appliesTo: 'assets',
    field: 'name',
    operator: 'startsWith',
    value: 'TEST_',
    status: 'applied',
    reason: null,
    source,
    excluded: 1,
    matchedNothing: false,
  };
}

function link(view: string, property: string, measuredAt: string): ConfiguredLinkRunDto {
  return { model: CORE, view, property, measuredAt };
}
