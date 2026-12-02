import { QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook, waitFor } from '@testing-library/react';
import type { ComponentType, ReactNode } from 'react';
import { describe, expect, it } from 'vitest';

import { HostApiProvider } from '../../app/HostApiContext';
import { AppStateProvider } from '../../app/state/AppStateProvider';
import { LanguageProvider } from '../../i18n/LanguageProvider';
import { createMockServices } from '../../services/mock/createMockServices';
import { ServicesProvider } from '../../services/ServicesContext';
import { makeMockHostApi } from '../../test/mockHostApi';
import { createTestQueryClient } from '../../test/renderWithQueryClient';

import { useAppShellViewModel } from './useAppShellViewModel';

describe(useAppShellViewModel.name, () => {
  it('exposes the active page and translated labels from app state', async () => {
    const { result } = renderHook(() => useAppShellViewModel(), {
      wrapper: createWrapper(makeMockHostApi()),
    });

    await waitFor(() => {
      expect(result.current.page).toBe('overview');
    });

    expect(result.current.pageLabel).toBe('Overview');
    expect(result.current.t('app.shortTitle')).toBe('Contextualization Quality');
  });

  describe('the spaces of a chosen location', () => {
    async function ready() {
      const view = renderHook(() => useAppShellViewModel(), { wrapper: createWrapper(makeMockHostApi()) });
      await waitFor(() => {
        expect(view.result.current.spaces.length).toBeGreaterThan(1);
        expect(view.result.current.locations.length).toBeGreaterThan(0);
      });
      return view;
    }
    const spaceIds = (spaces: readonly { id: string }[]) => spaces.map((space) => space.id).sort();

    it('are the only spaces offered, and every space again when the location is cleared', async () => {
      const { result } = await ready();
      const all = spaceIds(result.current.spaces);

      act(() => result.current.setFilter('locationId', 'demo-north-central'));

      await waitFor(() => expect(spaceIds(result.current.spaces)).toEqual(['demo-central', 'demo-north']));
      expect(all.length).toBeGreaterThan(2);

      act(() => result.current.setFilter('locationId', undefined));

      await waitFor(() => expect(spaceIds(result.current.spaces)).toEqual(all));
    });

    it('keep the chosen space when it is one of them', async () => {
      const { result } = await ready();
      act(() => result.current.setFilter('facilityId', 'demo-central'));

      act(() => result.current.setFilter('locationId', 'demo-north-central'));

      await waitFor(() => expect(result.current.filters.locationId).toBe('demo-north-central'));
      expect(result.current.filters.facilityId).toBe('demo-central');
    });

    it('reset the chosen space to All when the new location does not hold it', async () => {
      const { result } = await ready();
      act(() => result.current.setFilter('facilityId', 'demo-central'));

      act(() => result.current.setFilter('locationId', 'demo-north'));

      await waitFor(() => expect(result.current.filters.locationId).toBe('demo-north'));
      expect(result.current.filters.facilityId).toBeUndefined();
    });

    it('reset the chosen space to All when the location is not in the list', async () => {
      const { result } = await ready();
      act(() => result.current.setFilter('facilityId', 'demo-central'));

      act(() => result.current.setFilter('locationId', 'no-such-location'));

      await waitFor(() => expect(result.current.filters.facilityId).toBeUndefined());
    });

    it('keep the chosen space when the location is cleared', async () => {
      const { result } = await ready();
      act(() => result.current.setFilter('locationId', 'demo-north-central'));
      act(() => result.current.setFilter('facilityId', 'demo-central'));

      act(() => result.current.setFilter('locationId', undefined));

      await waitFor(() => expect(result.current.filters.locationId).toBeUndefined());
      expect(result.current.filters.facilityId).toBe('demo-central');
    });
  });
});

function createWrapper(api: ReturnType<typeof makeMockHostApi> | null): ComponentType<{ children: ReactNode }> {
  const queryClient = createTestQueryClient();
  const services = createMockServices({ latency: 0 });

  return ({ children }) => (
    <QueryClientProvider client={queryClient}>
      <ServicesProvider services={services}>
        <HostApiProvider api={api}>
          <LanguageProvider>
            <AppStateProvider>{children}</AppStateProvider>
          </LanguageProvider>
        </HostApiProvider>
      </ServicesProvider>
    </QueryClientProvider>
  );
}
