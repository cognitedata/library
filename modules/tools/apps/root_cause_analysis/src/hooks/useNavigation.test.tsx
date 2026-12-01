import { act, renderHook } from '@testing-library/react';
import type { ReactNode } from 'react';
import { describe, expect, it } from 'vitest';

import { NavigationProvider } from '@/contexts/NavigationProvider';
import { useNavigation } from '@/hooks/useNavigation';

function wrapper({ children }: { children: ReactNode }) {
  return <NavigationProvider>{children}</NavigationProvider>;
}

describe(useNavigation.name, () => {
  it('starts on landing with no active flow', () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });
    expect(result.current.currentPage).toBe('landing');
    expect(result.current.activeFlow).toBeNull();
  });

  it('startInvestigationFlow sets asset and moves to equipment overview', () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset: { space: 'cdf_cdm', externalId: 'asset-1', name: 'Pump A' },
          problemDescription: 'High vibration',
        },
      });
    });

    expect(result.current.activeFlow).toBe('investigation');
    expect(result.current.currentPage).toBe('equipment-overview');
    expect(result.current.selectedAsset?.name).toBe('Pump A');
    expect(result.current.problemDescription).toBe('High vibration');
  });

  it('updateStartingPoint updates asset and problem without leaving equipment overview', async () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset: { space: 'cdf_cdm', externalId: 'asset-1', name: 'Pump A' },
          problemDescription: 'High vibration',
        },
      });
    });

    await act(async () => {
      await result.current.updateStartingPoint({
        asset: { space: 'cdf_cdm', externalId: 'asset-1', name: 'Pump A' },
        problemDescription: 'Seal leak',
      });
    });

    expect(result.current.currentPage).toBe('equipment-overview');
    expect(result.current.problemDescription).toBe('Seal leak');
    expect(result.current.selectedAsset?.name).toBe('Pump A');
  });

  it('resetFlow clears state and returns to landing', () => {
    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset: { space: 'cdf_cdm', externalId: 'asset-1', name: 'Pump A' },
          problemDescription: 'High vibration',
        },
      });
    });

    act(() => {
      result.current.resetFlow();
    });

    expect(result.current.currentPage).toBe('landing');
    expect(result.current.activeFlow).toBeNull();
    expect(result.current.selectedAsset).toBeNull();
  });

  it('throws when used outside NavigationProvider', () => {
    expect(() => renderHook(() => useNavigation())).toThrow(
      'useNavigation must be used within NavigationProvider',
    );
  });
});
