import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { RcaCanvasExportProgressIndicator } from '@/components/rca/RcaCanvasExportProgressIndicator';

describe(RcaCanvasExportProgressIndicator.name, () => {
  it('renders the step message and animated progress bar', () => {
    const { container } = render(
      <RcaCanvasExportProgressIndicator
        progress={{
          message: 'Writing items to canvas…',
          percent: 76,
        }}
      />,
    );

    expect(screen.getByRole('status')).toHaveAttribute('aria-busy', 'true');
    expect(screen.getByText('Writing items to canvas…')).toBeInTheDocument();
    expect(
      screen.getByRole('progressbar', { name: 'Writing items to canvas…' }),
    ).toBeInTheDocument();
    expect(container.querySelector('.canvas-export-progress')).toBeInTheDocument();
  });
});
