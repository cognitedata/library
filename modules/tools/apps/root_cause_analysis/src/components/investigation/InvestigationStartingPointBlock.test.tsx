import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { InvestigationStartingPointBlock } from './InvestigationStartingPointBlock';

import { useNavigation } from '@/hooks/useNavigation';


vi.mock('@/hooks/useNavigation');

const mockUseNavigation = vi.mocked(useNavigation);

describe(InvestigationStartingPointBlock.name, () => {
  it('renders full-width chips, problem panel, and edit control', () => {
    mockUseNavigation.mockReturnValue({
      startingPoint: {
        asset: { space: 'cdf_cdm', externalId: 'pump-001', name: 'Feed Pump' },
        problemDescription: 'Leak',
      },
      updateStartingPoint: vi.fn(),
      activeSessionKey: 'session-1',
      investigationEvidenceCache: {},
      rcaCache: {},
    } as never);

    render(
      <InvestigationStartingPointBlock
        asset={{ space: 'cdf_cdm', externalId: 'pump-001', name: 'Feed Pump' }}
        problemDescription="Leak"
      />,
    );

    expect(screen.getByRole('button', { name: 'Edit starting point' })).toBeInTheDocument();
    expect(screen.getByText('Feed Pump').closest('.flex.w-full')).toBeInTheDocument();
    expect(screen.getByText('Problem description')).toBeInTheDocument();
    expect(screen.getByText('Leak')).toBeInTheDocument();
  });

  it('opens the edit dialog when edit is clicked without saved progress', async () => {
    mockUseNavigation.mockReturnValue({
      startingPoint: {
        asset: { space: 'cdf_cdm', externalId: 'pump-001', name: 'Feed Pump' },
        problemDescription: 'Leak',
      },
      updateStartingPoint: vi.fn(),
      activeSessionKey: 'session-1',
      investigationEvidenceCache: {},
      rcaCache: {},
    } as never);

    render(
      <InvestigationStartingPointBlock
        asset={{ space: 'cdf_cdm', externalId: 'pump-001', name: 'Feed Pump' }}
        problemDescription="Leak"
      />,
    );

    await userEvent.click(screen.getByRole('button', { name: 'Edit starting point' }));
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByLabelText('Problem description')).toHaveValue('Leak');
  });
});
