import type { CogniteClient } from '@cognite/sdk';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook, waitFor } from '@testing-library/react';
import type { ReactNode } from 'react';
import { beforeEach, afterEach, describe, expect, it, vi } from 'vitest';

import { useIntakeEntrySearch, executeIntakeEntrySearch } from '@/hooks/useIntakeEntrySearch';

const mockSearchAssetsWithAnd = vi.fn();
const mockSearchAssetsWithOr = vi.fn();
const mockSearchNotificationsByPrefix = vi.fn();

vi.mock('@/services/assetSearch', () => ({
  searchAssetsWithAnd: (...args: unknown[]) => mockSearchAssetsWithAnd(...args),
  searchAssetsWithOr: (...args: unknown[]) => mockSearchAssetsWithOr(...args),
}));

vi.mock('@/services/notificationSearch', () => ({
  searchNotificationsByPrefix: (...args: unknown[]) => mockSearchNotificationsByPrefix(...args),
}));

function wrapper({ children }: { children: ReactNode }) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>;
}

describe(useIntakeEntrySearch.name, () => {
  beforeEach(() => {
    vi.useFakeTimers();
    mockSearchAssetsWithAnd.mockReset().mockResolvedValue([]);
    mockSearchAssetsWithOr.mockReset().mockResolvedValue([]);
    mockSearchNotificationsByPrefix.mockReset().mockResolvedValue([]);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('debounces full asset search after input changes', async () => {
    const { result } = renderHook(() => useIntakeEntrySearch(), { wrapper });

    act(() => {
      result.current.search('EM7850H');
    });

    expect(result.current.activeQuery).toBe('');
    expect(mockSearchAssetsWithAnd).not.toHaveBeenCalled();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(300);
    });

    expect(result.current.activeQuery).toBe('EM7850H');

    await act(async () => {
      await Promise.resolve();
    });

    expect(mockSearchAssetsWithAnd).toHaveBeenCalledWith(expect.anything(), 'EM7850H');
  });

  it('clearSearch resets input and active query', () => {
    const { result } = renderHook(() => useIntakeEntrySearch(), { wrapper });

    act(() => {
      result.current.search('pump');
      result.current.clearSearch();
    });

    expect(result.current.inputQuery).toBe('');
    expect(result.current.activeQuery).toBe('');
  });
});

describe(`${useIntakeEntrySearch.name} query failures`, () => {
  beforeEach(() => {
    vi.useRealTimers();
    mockSearchAssetsWithAnd.mockReset().mockResolvedValue([]);
    mockSearchAssetsWithOr.mockReset().mockResolvedValue([]);
    mockSearchNotificationsByPrefix.mockReset().mockResolvedValue([]);
  });

  afterEach(() => {
    vi.useFakeTimers();
  });

  it('surfaces partial failure when only asset search fails', async () => {
    mockSearchAssetsWithAnd.mockRejectedValue(new Error('asset search down'));
    mockSearchNotificationsByPrefix.mockResolvedValue([
      {
        space: 'cdf_idm',
        externalId: 'notif-1',
        title: 'Alarm',
        description: 'Details',
      },
    ]);

    const { result } = renderHook(() => useIntakeEntrySearch(), { wrapper });

    act(() => {
      result.current.search('alarm');
    });

    await waitFor(() => {
      expect(result.current.partialSearchWarning).toMatch(/unable to check assets/i);
    });

    expect(result.current.results).toEqual([
      expect.objectContaining({ kind: 'notification' }),
    ]);
  });

  it('throws combined error when both searches fail', async () => {
    mockSearchAssetsWithAnd.mockRejectedValue(new Error('assets failed'));
    mockSearchNotificationsByPrefix.mockRejectedValue(new Error('notifications failed'));

    const { result } = renderHook(() => useIntakeEntrySearch(), { wrapper });

    act(() => {
      result.current.search('alarm');
    });

    await waitFor(() => {
      expect(result.current.error?.message).toMatch(/unable to check assets and notifications/i);
    });
  });
});

describe(executeIntakeEntrySearch.name, () => {
  const sdk = {} as CogniteClient;

  beforeEach(() => {
    mockSearchAssetsWithAnd.mockReset().mockResolvedValue([]);
    mockSearchAssetsWithOr.mockReset().mockResolvedValue([]);
    mockSearchNotificationsByPrefix.mockReset().mockResolvedValue([]);
  });

  it('falls back to OR asset search when both AND assets and prefix notifications are empty', async () => {
    mockSearchAssetsWithOr.mockResolvedValue([
      {
        space: 'cdf_cdm',
        externalId: 'pump-a',
        name: 'Pump A',
        description: '',
      },
    ]);

    const outcome = await executeIntakeEntrySearch(sdk, 'pump seal');

    expect(mockSearchAssetsWithAnd).toHaveBeenCalledWith(sdk, 'pump seal');
    expect(mockSearchNotificationsByPrefix).toHaveBeenCalledWith(sdk, 'pump seal');
    expect(mockSearchAssetsWithOr).toHaveBeenCalledWith(sdk, 'pump seal');
    expect(outcome.results).toEqual([
      expect.objectContaining({
        kind: 'asset',
        asset: expect.objectContaining({ externalId: 'pump-a' }),
      }),
    ]);
  });

  it('does not fall back to OR asset search when prefix notifications match', async () => {
    mockSearchNotificationsByPrefix.mockResolvedValue([
      {
        space: 'cdf_idm',
        externalId: 'notification-4c9e0513',
        title: 'Change transmitter',
        description: '',
      },
    ]);

    const outcome = await executeIntakeEntrySearch(
      sdk,
      'notification-4c9e0513-8665-4c5e-8878-dca168bc880b',
    );

    expect(mockSearchAssetsWithOr).not.toHaveBeenCalled();
    expect(outcome.results).toEqual([
      expect.objectContaining({ kind: 'notification' }),
    ]);
  });

  it('does not fall back to OR asset search when AND assets match', async () => {
    mockSearchAssetsWithAnd.mockResolvedValue([
      {
        space: 'cdf_cdm',
        externalId: 'c-501',
        name: 'C-501',
        description: 'Equipment C-501',
      },
    ]);

    await executeIntakeEntrySearch(sdk, 'c-501');

    expect(mockSearchAssetsWithOr).not.toHaveBeenCalled();
  });
});
