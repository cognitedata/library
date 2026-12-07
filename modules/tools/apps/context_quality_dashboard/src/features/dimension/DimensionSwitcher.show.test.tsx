import { screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { ProductShell } from '../../app/ProductShell';
import { CDF_CAPABILITIES } from '../../services/backendCapabilities';
import { createMockServices } from '../../services/mock/createMockServices';
import { renderOverview } from '../../test/renderOverview';

const CONFIGURED = {
  models: [
    {
      id: 'a:Model:v1',
      label: 'Model',
      groups: [
        {
          id: 'a:Model:v1/Widget',
          modelId: 'a:Model:v1',
          modelLabel: 'Model',
          viewLabel: 'Widget',
          metrics: [{ label: 'owner', modelId: 'a:Model:v1', view: 'Widget', totalCount: 10, linkedCount: 9, coveragePercent: 90 }],
        },
      ],
    },
  ],
};

describe('what the dimension switcher offers for each choice of Show', () => {
  beforeEach(() => {
    localStorage.setItem('context-quality-dashboard.language', 'en');
  });

  async function openSwitcher(show: string | undefined, configured: unknown = CONFIGURED) {
    const user = userEvent.setup();
    const services = createMockServices({ latency: 0 });
    vi.spyOn(services.qualityDashboardService, 'getConfiguredMetrics').mockResolvedValue(configured as never);
    renderOverview(
      <ProductShell
        hostInitialState={JSON.stringify({ page: 'dimensions', dimensionId: 'asset-hierarchy', ...(show === undefined ? {} : { show }) })}
      />,
      { services: { ...services, backend: { kind: 'cdf' as const, capabilities: CDF_CAPABILITIES } } }
    );
    await user.click(await screen.findByTestId('dimension-switcher'));
    return within(await screen.findByRole('listbox'));
  }

  it('offers the default dimensions and the configured views for both', async () => {
    const list = await openSwitcher(undefined);

    expect(list.getByText('Files')).toBeInTheDocument();
    expect(await list.findByText('Widget')).toBeInTheDocument();
  });

  it('offers only the default dimensions for default', async () => {
    const list = await openSwitcher('default');

    expect(list.getByText('Files')).toBeInTheDocument();
    expect(list.queryByText('Widget')).not.toBeInTheDocument();
  });

  it('offers only the configured views for configured only', async () => {
    const list = await openSwitcher('configured');

    expect(await list.findByText('Widget')).toBeInTheDocument();
    expect(list.queryByText('Files')).not.toBeInTheDocument();
  });

  it('keeps the default dimensions for configured only when there are no configured views to offer instead', async () => {
    const list = await openSwitcher('configured', { models: [] });

    expect(list.getByText('Files')).toBeInTheDocument();
  });
});
