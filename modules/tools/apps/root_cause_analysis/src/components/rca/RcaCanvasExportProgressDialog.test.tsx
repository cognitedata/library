import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { RcaCanvasExportProgressDialog } from '@/components/rca/RcaCanvasExportProgressDialog';

describe(RcaCanvasExportProgressDialog.name, () => {
  it('renders progress in a modal when open', () => {
    render(
      <RcaCanvasExportProgressDialog
        open
        progress={{
          message: 'Analyzing RCA layout and selecting evidence…',
          percent: 42,
        }}
      />,
    );

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(
      screen.getByText(/this may take a moment while evidence is placed on the canvas/i),
    ).toBeInTheDocument();
    expect(
      screen.getByText('Analyzing RCA layout and selecting evidence…'),
    ).toBeInTheDocument();
    expect(screen.getByRole('status')).toBeInTheDocument();
  });

  it('renders an open button when the canvas is ready', async () => {
    const user = userEvent.setup();
    const onOpenCanvas = vi.fn();

    render(
      <RcaCanvasExportProgressDialog
        open
        progress={null}
        canvasLink="https://fusion.test/canvas/canvas-new"
        onOpenCanvas={onOpenCanvas}
      />,
    );

    expect(
      screen.getByRole('dialog', { name: /industrial canvas ready/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/open it in fusion when you are ready to review it/i),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /open in fusion/i }));
    expect(onOpenCanvas).toHaveBeenCalledTimes(1);
  });

  it('renders nothing when closed or progress is missing', () => {
    const { container, rerender } = render(
      <RcaCanvasExportProgressDialog
        open={false}
        progress={{ message: 'Creating industrial canvas…', percent: 28 }}
      />,
    );

    expect(container).toBeEmptyDOMElement();

    rerender(
      <RcaCanvasExportProgressDialog open progress={null} />,
    );

    expect(container).toBeEmptyDOMElement();
  });
});
