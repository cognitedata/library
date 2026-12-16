import { screen } from '@testing-library/react';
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
      { label: 'North', totalCount: 4, linkedCount: 3, coveragePercent: 75 },
      { label: '(not set)', totalCount: 0, linkedCount: 0, coveragePercent: null },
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
});
