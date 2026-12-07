import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { createMockServices } from '../../services/mock/createMockServices';
import type { RunService } from '../../services/RunService';
import { renderOverview } from '../../test/renderOverview';

import { RunSetupButton } from './RunSetupButton';

describe(RunSetupButton.name, () => {
  beforeEach(() => {
    localStorage.setItem('context-quality-dashboard.language', 'en');
  });

  it('opens the run setup with the choices it was given', async () => {
    const user = userEvent.setup();
    renderButton();

    await user.click(screen.getByRole('button', { name: 'Run Files' }));

    expect(await screen.findByTestId('run-setup-dialog')).toBeInTheDocument();
    expect(screen.getByRole('radio', { name: 'Choose dimensions' })).toBeChecked();
    expect(screen.getByRole('checkbox', { name: 'Files' })).toBeChecked();
  });

  it('does not start a run itself', async () => {
    const user = userEvent.setup();
    const runService = runServiceWith(false);
    renderButton({ runService });

    await user.click(screen.getByRole('button', { name: 'Run Files' }));

    await screen.findByTestId('run-setup-dialog');
    expect(runService.start).not.toHaveBeenCalled();
  });

  it('is disabled, and says why, while a run it did not start is going on', async () => {
    renderButton({ runService: runServiceWith(true) });

    await waitFor(() => expect(screen.getByRole('button', { name: 'Run Files' })).toBeDisabled());
    expect(screen.getByText(/A run is in progress \(it may be the scheduled one\)/)).toBeInTheDocument();
  });

  it('is disabled, with the reason it was given, when it is not allowed to run', () => {
    renderButton({ runEnabled: false, disabledTooltip: 'Nothing has changed' });

    expect(screen.getByRole('button', { name: 'Run Files' })).toBeDisabled();
    expect(screen.getByText('Nothing has changed')).toBeInTheDocument();
  });

  it('shows nothing where no run can be started', () => {
    renderButton({ runService: null });

    expect(screen.queryByRole('button', { name: 'Run Files' })).toBeNull();
  });
});

type Options = {
  runService?: RunService | null;
  runEnabled?: boolean;
  disabledTooltip?: string | null;
};

function renderButton({ runService = runServiceWith(false), runEnabled, disabledTooltip }: Options = {}) {
  return renderOverview(
    <RunSetupButton
      preset={{ dimensions: { kind: 'some', ids: ['files'] } }}
      label="Run Files"
      testKey="dimension-files"
      runEnabled={runEnabled}
      disabledTooltip={disabledTooltip}
    />,
    { services: { ...createMockServices({ latency: 0 }), runService } }
  );
}

function runServiceWith(elsewhere: boolean): RunService & { start: ReturnType<typeof vi.fn> } {
  return {
    start: vi.fn(async () => ({ executionId: 'exec-1' })),
    getStatus: vi.fn(async () => 'completed' as const),
    findRunning: vi.fn(async () => elsewhere),
  };
}
