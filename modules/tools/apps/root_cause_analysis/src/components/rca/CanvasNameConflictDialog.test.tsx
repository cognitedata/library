import { render, screen, fireEvent } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { CanvasNameConflictDialog } from './CanvasNameConflictDialog';

import type { CanvasSummary } from '@/work_package_backend';

const mockConflicts: CanvasSummary[] = [
  {
    space: 'space-1',
    externalId: 'canvas-1',
    name: 'Test Canvas',
  },
];

describe(CanvasNameConflictDialog.name, () => {
  it('renders nothing when closed', () => {
    const { container } = render(
      <CanvasNameConflictDialog
        open={false}
        canvasName="Test Canvas"
        conflicts={mockConflicts}
        canOverwrite={true}
        isBusy={false}
        onOverwrite={vi.fn()}
        onCreateNewName={vi.fn()}
        onCancel={vi.fn()}
      />,
    );

    expect(container).toBeEmptyDOMElement();
  });

  it('renders basic dialog when open', () => {
    render(
      <CanvasNameConflictDialog
        open={true}
        canvasName="My RCA Canvas"
        conflicts={mockConflicts}
        canOverwrite={true}
        isBusy={false}
        onOverwrite={vi.fn()}
        onCreateNewName={vi.fn()}
        onCancel={vi.fn()}
      />,
    );

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText('Canvas already exists')).toBeInTheDocument();
    expect(screen.getByText('My RCA Canvas')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Overwrite existing' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Create new' })).toBeInTheDocument();
  });

  it('handles multiple matches warning', () => {
    const conflictsWithMultiple: CanvasSummary[] = [
      { space: 's1', externalId: 'c1', name: 'Dup' },
      { space: 's2', externalId: 'c2', name: 'Dup' },
    ];

    render(
      <CanvasNameConflictDialog
        open={true}
        canvasName="Dup"
        conflicts={conflictsWithMultiple}
        canOverwrite={true}
        isBusy={false}
        onOverwrite={vi.fn()}
        onCreateNewName={vi.fn()}
        onCancel={vi.fn()}
      />,
    );

    expect(
      screen.getByText('2 canvases share this name. Choose a new name to avoid overwriting the wrong canvas.'),
    ).toBeInTheDocument();
  });

  it('does not render Overwrite button when canOverwrite is false', () => {
    render(
      <CanvasNameConflictDialog
        open={true}
        canvasName="My RCA Canvas"
        conflicts={mockConflicts}
        canOverwrite={false}
        isBusy={false}
        onOverwrite={vi.fn()}
        onCreateNewName={vi.fn()}
        onCancel={vi.fn()}
      />,
    );

    expect(screen.queryByRole('button', { name: 'Overwrite existing' })).not.toBeInTheDocument();
  });

  it('triggers correct callbacks when buttons are clicked', () => {
    const onOverwrite = vi.fn();
    const onCreateNewName = vi.fn();
    const onCancel = vi.fn();

    render(
      <CanvasNameConflictDialog
        open={true}
        canvasName="My RCA Canvas"
        conflicts={mockConflicts}
        canOverwrite={true}
        isBusy={false}
        onOverwrite={onOverwrite}
        onCreateNewName={onCreateNewName}
        onCancel={onCancel}
      />,
    );

    fireEvent.click(screen.getByRole('button', { name: 'Overwrite existing' }));
    expect(onOverwrite).toHaveBeenCalledOnce();

    fireEvent.click(screen.getByRole('button', { name: 'Create new' }));
    expect(onCreateNewName).toHaveBeenCalledOnce();

    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(onCancel).toHaveBeenCalledOnce();
  });

  it('disables all buttons and displays loader/busy state when isBusy is true', () => {
    render(
      <CanvasNameConflictDialog
        open={true}
        canvasName="My RCA Canvas"
        conflicts={mockConflicts}
        canOverwrite={true}
        isBusy={true}
        busyLabel="Publishing to CDF..."
        onOverwrite={vi.fn()}
        onCreateNewName={vi.fn()}
        onCancel={vi.fn()}
      />,
    );

    // Loader is active and busy label displayed
    expect(screen.getByText('Publishing to CDF...')).toBeInTheDocument();

    // Buttons are disabled
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Overwrite existing' })).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Create new' })).toBeDisabled();
  });

  it('renders progress indicator when progress is provided in busy state', () => {
    render(
      <CanvasNameConflictDialog
        open={true}
        canvasName="My RCA Canvas"
        conflicts={mockConflicts}
        canOverwrite={true}
        isBusy={true}
        progress={{
          message: 'Exporting elements to canvas...',
          percent: 75,
        }}
        onOverwrite={vi.fn()}
        onCreateNewName={vi.fn()}
        onCancel={vi.fn()}
      />,
    );

    expect(screen.getByText('Exporting elements to canvas...')).toBeInTheDocument();
    expect(screen.getByRole('status')).toBeInTheDocument();
  });
});
