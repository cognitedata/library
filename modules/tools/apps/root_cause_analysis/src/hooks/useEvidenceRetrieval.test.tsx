import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { renderHook, waitFor } from '@testing-library/react';
import type { ReactNode } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useEvidenceRetrieval } from '@/hooks/useEvidenceRetrieval';
import { callEvidenceRetrievalAgent } from '@/services/evidenceRetrievalAgent';

vi.mock('@/services/evidenceRetrievalAgent', () => ({
  callEvidenceRetrievalAgent: vi.fn(),
}));

const mockCallAgent = vi.mocked(callEvidenceRetrievalAgent);

const context = {
  assetSpace: 'cdf_cdm',
  assetExternalId: 'pump-001',
  problemDescription: 'High vibration',
};

const evidence = {
  files: [],
  timeSeries: [{ space: 'cdf_cdm', externalId: 'ts-1' }],
  workOrders: [],
  notifications: [],
  assets: [],
};

const conversation = [
  { role: 'user' as const, content: { type: 'text' as const, text: 'Retrieve evidence' } },
  { role: 'agent' as const, content: { type: 'text' as const, text: '{"time_series":[]}' } },
];

function wrapper({ children }: { children: ReactNode }) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>;
}

beforeEach(() => {
  mockCallAgent.mockReset();
});

describe(useEvidenceRetrieval.name, () => {
  it('returns null conversation while loading', () => {
    mockCallAgent.mockImplementation(() => new Promise(() => undefined));

    const { result } = renderHook(() => useEvidenceRetrieval(context), { wrapper });

    expect(result.current.isLoading).toBe(true);
    expect(result.current.conversation).toBeNull();
  });

  it('returns null conversation when the agent response has no messages', async () => {
    mockCallAgent.mockResolvedValue({ evidence, conversation: [] });

    const { result } = renderHook(() => useEvidenceRetrieval(context), { wrapper });

    await waitFor(() => {
      expect(result.current.isLoading).toBe(false);
      expect(result.current.data?.evidence).toEqual(evidence);
      expect(result.current.conversation).toBeNull();
    });
  });

  it('exposes agent conversation when retrieval succeeds', async () => {
    mockCallAgent.mockResolvedValue({ evidence, conversation });

    const { result } = renderHook(() => useEvidenceRetrieval(context), { wrapper });

    await waitFor(() => {
      expect(result.current.conversation).toHaveLength(2);
      expect(result.current.data?.evidence).toEqual(evidence);
    });
  });

  it('does not fetch when context is null', () => {
    const { result } = renderHook(() => useEvidenceRetrieval(null), { wrapper });

    expect(result.current.isLoading).toBe(false);
    expect(mockCallAgent).not.toHaveBeenCalled();
  });

  it('fetches again when refreshKey changes', async () => {
    mockCallAgent.mockResolvedValue({ evidence, conversation });

    const { rerender } = renderHook(
      ({ refreshKey }: { refreshKey: number }) =>
        useEvidenceRetrieval(context, { refreshKey }),
      { wrapper, initialProps: { refreshKey: 0 } },
    );

    await waitFor(() => {
      expect(mockCallAgent).toHaveBeenCalledTimes(1);
    });

    rerender({ refreshKey: 1 });

    await waitFor(() => {
      expect(mockCallAgent).toHaveBeenCalledTimes(2);
    });
  });

  it('keeps conversation after the query is disabled', async () => {
    mockCallAgent.mockResolvedValue({ evidence, conversation });

    const { result, rerender } = renderHook(
      ({ enabled }: { enabled: boolean }) =>
        useEvidenceRetrieval(enabled ? context : null, { enabled }),
      {
        wrapper,
        initialProps: { enabled: true },
      },
    );

    await waitFor(() => {
      expect(result.current.conversation).toHaveLength(2);
    });

    rerender({ enabled: false });

    await waitFor(() => {
      expect(result.current.data).toBeUndefined();
      expect(result.current.conversation).toHaveLength(2);
    });
  });
});
