import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { useChangeStartingPointViewModel } from './useChangeStartingPointViewModel';

import type { StartingPointData } from '@/types/startingPoint';

const mockResolveAssetFromRef = vi.fn();

vi.mock('@/services/resolveIntakeAsset', () => ({
  resolveAssetFromRef: (...args: unknown[]) => mockResolveAssetFromRef(...args),
}));

const initialStartingPoint: StartingPointData = {
  asset: {
    space: 'cdf_cdm',
    externalId: 'pump-1',
    name: 'Pump',
    description: 'Feed pump',
  },
  problemDescription: 'High vibration',
  notification: {
    space: 'cdf_idm',
    externalId: 'notif-1',
    title: 'Alarm',
    description: 'Alarm details',
  },
};

describe(useChangeStartingPointViewModel.name, () => {
  it('initializes from starting point data', () => {
    const onSave = vi.fn();
    const { result } = renderHook(() =>
      useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
    );

    expect(result.current.resolvedAsset?.externalId).toBe('pump-1');
    expect(result.current.problemDescription).toBe('High vibration');
    expect(result.current.selectedNotification?.externalId).toBe('notif-1');
    expect(result.current.canSave).toBe(true);
  });

  it('saveChanges calls onSave with trimmed starting point', () => {
    const onSave = vi.fn();
    const { result } = renderHook(() =>
      useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
    );

    act(() => {
      result.current.setProblemDescription('  Updated description  ');
    });

    act(() => {
      result.current.saveChanges();
    });

    expect(onSave).toHaveBeenCalledWith({
      asset: {
        ...initialStartingPoint.asset,
        sourceId: undefined,
      },
      problemDescription: 'Updated description',
      notification: initialStartingPoint.notification,
    });
  });

  it('resolves linked asset when notification with assetRef is selected', async () => {
    mockResolveAssetFromRef.mockResolvedValue({
      space: 'cdf_cdm',
      externalId: 'pump-linked',
      name: 'Linked Pump',
      description: 'From notification',
    });

    const onSave = vi.fn();
    const { result } = renderHook(() =>
      useChangeStartingPointViewModel({
        initialStartingPoint: {
          asset: initialStartingPoint.asset,
          problemDescription: '',
        },
        onSave,
      }),
    );

    act(() => {
      result.current.handleSelectResult({
        kind: 'notification',
        notification: {
          space: 'cdf_idm',
          externalId: 'notif-linked',
          title: 'Alarm',
          description: 'Details',
          assetRef: { space: 'cdf_cdm', externalId: 'pump-linked' },
        },
      });
    });

    await waitFor(() => {
      expect(result.current.resolvedAsset?.externalId).toBe('pump-linked');
    });
    expect(result.current.problemDescription).toContain('Alarm');
  });

  it('clearAssetOnly removes asset but keeps notification', () => {
    const onSave = vi.fn();
    const { result } = renderHook(() =>
      useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
    );

    act(() => {
      result.current.clearAssetOnly();
    });

    expect(result.current.resolvedAsset).toBeNull();
    expect(result.current.selectedNotification?.externalId).toBe('notif-1');
    expect(result.current.canSave).toBe(false);
  });

  it('clearSelection resets notification, asset, and description', () => {
    const onSave = vi.fn();
    const { result } = renderHook(() =>
      useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
    );

    act(() => {
      result.current.clearSelection();
    });

    expect(result.current.resolvedAsset).toBeNull();
    expect(result.current.selectedNotification).toBeNull();
    expect(result.current.problemDescription).toBe('');
    expect(result.current.showUnifiedSearch).toBe(true);
  });
});
