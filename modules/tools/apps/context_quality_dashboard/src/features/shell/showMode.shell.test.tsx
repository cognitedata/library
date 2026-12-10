import { screen, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it } from 'vitest';

import { ProductShell } from '../../app/ProductShell';
import { renderOverview } from '../../test/renderOverview';

describe('what the Show control does to the rest of the dashboard', () => {
  beforeEach(() => {
    localStorage.setItem('context-quality-dashboard.language', 'en');
  });

  function renderShell(state: Record<string, unknown>) {
    return renderOverview(<ProductShell hostInitialState={JSON.stringify(state)} />);
  }

  it('leaves every page tab for both and for default', async () => {
    renderShell({ page: 'overview', show: 'default' });

    expect(await screen.findByRole('tab', { name: 'Issues' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Dimensions' })).toBeInTheDocument();
  });

  it('takes the Issues tab away for configured only, and keeps Dimensions, where the configured views are', async () => {
    renderShell({ page: 'overview', show: 'configured' });

    expect(await screen.findByRole('tab', { name: 'Dimensions' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Configuration' })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: 'Issues' })).not.toBeInTheDocument();
  });

  it('opens the Overview instead of Issues when a shared link asks for Issues with configured only', async () => {
    renderShell({ page: 'issues', show: 'configured' });

    await waitFor(() => expect(screen.getByRole('tab', { name: 'Overview', selected: true })).toBeInTheDocument());
  });

  it('does not change the download of unlinked items', async () => {
    renderShell({ page: 'overview', show: 'configured' });

    expect(await screen.findByTestId('download-unlinked')).toBeInTheDocument();
  });
});
