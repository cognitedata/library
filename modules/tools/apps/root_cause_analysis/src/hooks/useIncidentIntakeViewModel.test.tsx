import { act, renderHook, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useIncidentIntakeViewModel } from './useIncidentIntakeViewModel';

const mockStartInvestigationFlow = vi.fn();
const mockResolveAssetFromRef = vi.fn();

vi.mock('@/hooks/useNavigation', () => ({
  useNavigation: () => ({
    startInvestigationFlow: mockStartInvestigationFlow,
  }),
}));

vi.mock('@/services/resolveIntakeAsset', () => ({
  resolveAssetFromRef: (...args: unknown[]) => mockResolveAssetFromRef(...args),
}));

describe(useIncidentIntakeViewModel.name, () => {
  beforeEach(() => {
    mockStartInvestigationFlow.mockReset();
    mockResolveAssetFromRef.mockReset();
  });

  it('selecting an asset enables start when problem description is set', () => {
    const { result } = renderHook(() => useIncidentIntakeViewModel());

    act(() => {
      result.current.handleSelectResult({
        kind: 'asset',
        asset: {
          space: 'cdf_cdm',
          externalId: 'pump-1',
          name: 'Pump',
          description: 'Feed pump',
        },
      });
      result.current.setProblemDescription('High vibration');
    });

    expect(result.current.canStart).toBe(true);
    expect(result.current.showUnifiedSearch).toBe(false);
  });

  it('selecting a notification without linked asset requires manual asset selection', () => {
    const { result } = renderHook(() => useIncidentIntakeViewModel());

    act(() => {
      result.current.handleSelectResult({
        kind: 'notification',
        notification: {
          space: 'cdf_idm',
          externalId: 'notif-1',
          title: 'Alarm',
          description: 'Alarm details',
        },
      });
    });

    expect(result.current.needsManualAsset).toBe(true);
    expect(result.current.canStart).toBe(false);
  });

  it('starts investigation with asset and optional notification', async () => {
    mockResolveAssetFromRef.mockResolvedValue({
      space: 'cdf_cdm',
      externalId: 'pump-1',
      name: 'Pump',
      description: 'Feed pump',
    });

    const { result } = renderHook(() => useIncidentIntakeViewModel());

    act(() => {
      result.current.handleSelectResult({
        kind: 'notification',
        notification: {
          space: 'cdf_idm',
          externalId: 'notif-1',
          title: 'Alarm',
          description: 'Alarm details',
          assetRef: { space: 'cdf_cdm', externalId: 'pump-1' },
        },
      });
    });

    await waitFor(() => expect(result.current.resolvedAsset?.externalId).toBe('pump-1'));

    act(() => {
      result.current.setProblemDescription('High vibration');
    });

    act(() => {
      result.current.startInvestigation();
    });

    expect(mockStartInvestigationFlow).toHaveBeenCalledWith({
      startingPoint: {
        asset: {
          space: 'cdf_cdm',
          externalId: 'pump-1',
          name: 'Pump',
          description: 'Feed pump',
          sourceId: undefined,
        },
        problemDescription: 'High vibration',
        notification: expect.objectContaining({ externalId: 'notif-1' }),
      },
    });
  });
});
