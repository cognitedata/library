import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { InvestigationCacheBanner } from '@/components/investigation/InvestigationCacheBanner';

describe(InvestigationCacheBanner.name, () => {
  it('shows checking state while cache lookup is in progress', () => {
    render(
      <InvestigationCacheBanner
        layerLabel="evidence"
        savedAt={null}
        isChecking
        onUseCached={vi.fn()}
        onRunFresh={vi.fn()}
      />,
    );

    expect(screen.getByText(/checking for saved data/i)).toBeInTheDocument();
  });

  it('renders nothing when no saved timestamp exists', () => {
    const { container } = render(
      <InvestigationCacheBanner
        layerLabel="evidence"
        savedAt={null}
        isChecking={false}
        onUseCached={vi.fn()}
        onRunFresh={vi.fn()}
      />,
    );

    expect(container).toBeEmptyDOMElement();
  });

  it('offers cached and fresh actions when saved data exists', async () => {
    const user = userEvent.setup();
    const onUseCached = vi.fn();
    const onRunFresh = vi.fn();

    render(
      <InvestigationCacheBanner
        layerLabel="RCA analysis"
        savedAt={new Date().toISOString()}
        isChecking={false}
        onUseCached={onUseCached}
        onRunFresh={onRunFresh}
      />,
    );

    expect(screen.getByText(/saved rca analysis found/i)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Use cached' }));
    await user.click(screen.getByRole('button', { name: 'Run fresh' }));

    expect(onUseCached).toHaveBeenCalledTimes(1);
    expect(onRunFresh).toHaveBeenCalledTimes(1);
  });
});
