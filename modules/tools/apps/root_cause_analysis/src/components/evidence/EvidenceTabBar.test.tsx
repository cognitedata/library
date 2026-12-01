import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { EvidenceTabBar } from '@/components/evidence/EvidenceTabBar';
import type { ParsedEvidence } from '@/services/dataRetrievalTypes';

const evidence: ParsedEvidence = {
  files: [{ space: 'sp', externalId: 'f1', name: 'Manual' }],
  timeSeries: [
    { space: 'sp', externalId: 'ts1', name: 'Pressure' },
    { space: 'sp', externalId: 'ts2', name: 'Temp' },
  ],
  notifications: [],
  workOrders: [{ space: 'sp', externalId: 'wo1', name: 'WO 1' }],
  assets: [],
};

describe(EvidenceTabBar.name, () => {
  it('renders tab labels with evidence counts', () => {
    render(
      <EvidenceTabBar
        activeTab="files"
        onActiveTabChange={vi.fn()}
        evidence={evidence}
      />,
    );

    expect(screen.getByRole('tab', { name: /files/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /time series/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /work orders/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /notifications/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /related assets/i })).toBeInTheDocument();
    expect(within(screen.getByRole('tab', { name: /files/i })).getByText('1')).toBeInTheDocument();
    expect(within(screen.getByRole('tab', { name: /time series/i })).getByText('2')).toBeInTheDocument();
  });

  it('marks the active tab as selected', () => {
    render(
      <EvidenceTabBar
        activeTab="files"
        onActiveTabChange={vi.fn()}
        evidence={evidence}
      />,
    );

    expect(screen.getByRole('tab', { name: /files/i })).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByRole('tab', { name: /time series/i })).toHaveAttribute(
      'aria-selected',
      'false',
    );
  });

  it('calls onActiveTabChange when a tab is clicked', async () => {
    const user = userEvent.setup();
    const onActiveTabChange = vi.fn();

    render(
      <EvidenceTabBar
        activeTab="files"
        onActiveTabChange={onActiveTabChange}
        evidence={evidence}
      />,
    );

    await user.click(screen.getByRole('tab', { name: /work orders/i }));
    expect(onActiveTabChange).toHaveBeenCalledWith('workOrders');
  });
});
