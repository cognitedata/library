import { render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { ChangeStartingPointDialog } from './ChangeStartingPointDialog';

import type { StartingPointData } from '@/types/startingPoint';

vi.mock('@/hooks/useChangeStartingPointViewModel', () => ({
  useChangeStartingPointViewModel: () => ({
    selectedNotification: {
      space: 'cdf_idm',
      externalId: 'notif-1',
      title: 'Alarm',
      description: 'Alarm details',
    },
    resolvedAsset: {
      space: 'cdf_cdm',
      externalId: 'pump-001',
      name: 'G2528',
      description: 'PUMP, PRETREATER CHARGE',
    },
    problemDescription: 'High vibration',
    isResolvingAsset: false,
    resolveError: null,
    showUnifiedSearch: false,
    needsManualAsset: false,
    canSave: true,
    setProblemDescription: vi.fn(),
    handleSelectResult: vi.fn(),
    handleManualAssetSelect: vi.fn(),
    clearSelection: vi.fn(),
    clearAssetOnly: vi.fn(),
    saveChanges: vi.fn(),
  }),
}));

const startingPoint: StartingPointData = {
  asset: {
    space: 'cdf_cdm',
    externalId: 'pump-001',
    name: 'G2528',
    description: 'PUMP, PRETREATER CHARGE',
  },
  problemDescription: 'High vibration',
  notification: {
    space: 'cdf_idm',
    externalId: 'notif-1',
    title: 'Alarm',
    description: 'Alarm details',
  },
};

describe(ChangeStartingPointDialog.name, () => {
  it('renders full-width selection chips with clear actions', () => {
    render(
      <ChangeStartingPointDialog
        open
        onOpenChange={vi.fn()}
        startingPoint={startingPoint}
        onSave={vi.fn()}
      />,
    );

    const assetChip = screen.getByText('G2528').closest('.flex.w-full');
    expect(assetChip).toBeInTheDocument();
    expect(screen.getByText('PUMP, PRETREATER CHARGE')).toBeInTheDocument();
    expect(screen.getByText('pump-001')).toHaveClass('font-mono');
    expect(screen.getByRole('button', { name: 'Clear selected asset' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Clear selected notification' })).toBeInTheDocument();
  });
});
