import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { InvestigationProgressConfirmDialog } from './InvestigationProgressConfirmDialog';

describe(InvestigationProgressConfirmDialog.name, () => {
  it('renders the shared confirmation copy and actions', () => {
    render(
      <InvestigationProgressConfirmDialog
        open
        onOpenChange={vi.fn()}
        onConfirm={vi.fn()}
      />,
    );

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText('Change equipment or problem?')).toBeInTheDocument();
    expect(screen.getByText(/saved evidence or analysis/i)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Continue' })).toBeInTheDocument();
  });

  it('calls onConfirm when Continue is clicked', async () => {
    const onConfirm = vi.fn();
    render(
      <InvestigationProgressConfirmDialog
        open
        onOpenChange={vi.fn()}
        onConfirm={onConfirm}
      />,
    );

    await userEvent.click(screen.getByRole('button', { name: 'Continue' }));
    expect(onConfirm).toHaveBeenCalledOnce();
  });
});
