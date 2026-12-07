import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it } from 'vitest';

import { LanguageProvider } from '../../i18n/LanguageProvider';
import type { ConfiguredLinkRunDto, DimensionId } from '../../types';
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

  it('says that the daily run measures the default metrics only', () => {
    renderPanel({});

    expect(screen.getByTestId('last-runs-daily')).toHaveTextContent('The daily run measures the default metrics only');
  });
});

type Options = {
  dimensionRuns?: Partial<Record<DimensionId, string>>;
  links?: readonly ConfiguredLinkRunDto[];
};

function renderPanel({ dimensionRuns, links = [] }: Options) {
  const deps = { useDimensionRuns: () => dimensionRuns, useLinkRuns: () => links };
  return render(
    <LanguageProvider>
      <LastRunsViewModelContext.Provider value={deps}>
        <LastRunsPanel />
      </LastRunsViewModelContext.Provider>
    </LanguageProvider>
  );
}

function link(view: string, property: string, measuredAt: string): ConfiguredLinkRunDto {
  return { model: CORE, view, property, measuredAt };
}
