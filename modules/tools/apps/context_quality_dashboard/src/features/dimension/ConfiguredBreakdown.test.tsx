import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { translate } from '../../i18n/messages';
import { createMockServices } from '../../services/mock/createMockServices';
import { renderOverview } from '../../test/renderOverview';
import type { ConfiguredBreakdownDto } from '../../types';

import { ConfiguredBreakdown } from './ConfiguredBreakdown';

const KEY = { modelId: 'a:Model:v1', view: 'Widget', property: 'owner' };

function breakdown(by: string): ConfiguredBreakdownDto {
  return {
    key: KEY,
    by,
    buckets: [
      { id: 'v:North', label: 'North', totalCount: 4, linkedCount: 3, coveragePercent: 75 },
      { id: 's:notset', label: '(not set)', totalCount: 0, linkedCount: 0, coveragePercent: null },
    ],
  };
}

function renderBreakdown(result: ConfiguredBreakdownDto[]) {
  const services = createMockServices({ latency: 0 });
  vi.spyOn(services.qualityDashboardService, 'getConfiguredBreakdowns').mockResolvedValue(result);
  renderOverview(<ConfiguredBreakdown metricKey={KEY} filters={{}} t={(key) => translate(key, 'en')} />, { services });
}

describe(ConfiguredBreakdown.name, () => {
  it('shows a bar for each bucket, with its coverage and counts', async () => {
    renderBreakdown([breakdown('plant')]);

    expect(await screen.findByText('North')).toBeInTheDocument();
    expect(screen.getByText('75% linked · 3 of 4')).toBeInTheDocument();
    expect(screen.getByText('(not set)')).toBeInTheDocument();
    expect(screen.getByText('0 of 0')).toBeInTheDocument();
  });

  it('shows nothing for a metric the file gave no breakdown', async () => {
    renderBreakdown([]);

    await Promise.resolve();
    expect(screen.queryByRole('region')).not.toBeInTheDocument();
  });

  it('says the breakdown could not be loaded, and loads it again on retry, instead of showing nothing', async () => {
    const services = createMockServices({ latency: 0 });
    const load = vi
      .spyOn(services.qualityDashboardService, 'getConfiguredBreakdowns')
      .mockRejectedValueOnce(new Error('records unavailable'))
      .mockResolvedValue([breakdown('plant')]);
    renderOverview(<ConfiguredBreakdown metricKey={KEY} filters={{}} t={(key) => translate(key, 'en')} />, { services });

    expect(await screen.findByRole('alert')).toHaveTextContent('The breakdown could not be loaded.');
    await userEvent.click(screen.getByRole('button', { name: 'Try again' }));

    expect(await screen.findByText('North')).toBeInTheDocument();
    expect(load).toHaveBeenCalledTimes(2);
  });
});
