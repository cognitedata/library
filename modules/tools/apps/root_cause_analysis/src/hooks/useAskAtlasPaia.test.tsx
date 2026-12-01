import type { HostAppAPI } from '@cognite/app-sdk';
import { act, renderHook, waitFor } from '@testing-library/react';
import type { ReactNode } from 'react';
import { describe, expect, it, vi } from 'vitest';

import { HostAppContext } from '@/contexts/hostAppContext';
import { useAskAtlasPaia } from '@/hooks/useAskAtlasPaia';
import type { OpenAskAtlasPaiaParams } from '@/services/openAskAtlasPaia';

function createWrapper(api: HostAppAPI | null) {
  return ({ children }: { children: ReactNode }) => (
    <HostAppContext.Provider value={api}>{children}</HostAppContext.Provider>
  );
}

describe(useAskAtlasPaia.name, () => {
  it('reports an error when the host API is unavailable', async () => {
    const openAskAtlas = vi.fn(async () => undefined);
    const { result } = renderHook(() => useAskAtlasPaia({ openAskAtlas }), {
      wrapper: createWrapper(null),
    });

    await act(async () => {
      await expect(
        result.current.openAskAtlas({
          sessionKey: 'session-1',
          rcaText: '# RCA draft',
        }),
      ).rejects.toThrow(/fusion/i);
    });

    expect(openAskAtlas).not.toHaveBeenCalled();
    expect(result.current.error?.message).toMatch(/fusion/i);
  });

  it('opens PAIA through the service when the host API is available', async () => {
    const api = {
      sendAgentLayoutMode: vi.fn(async () => undefined),
    } as unknown as HostAppAPI;
    const openAskAtlas = vi.fn(async (_hostApi: HostAppAPI, params: OpenAskAtlasPaiaParams) => {
      expect(params).toEqual({ sessionKey: 'session-1', rcaText: '# RCA draft' });
    });

    const { result } = renderHook(() => useAskAtlasPaia({ openAskAtlas }), {
      wrapper: createWrapper(api),
    });

    await act(async () => {
      await result.current.openAskAtlas({
        sessionKey: 'session-1',
        rcaText: '# RCA draft',
      });
    });

    await waitFor(() => {
      expect(result.current.isOpening).toBe(false);
    });
    expect(openAskAtlas).toHaveBeenCalledWith(api, {
      sessionKey: 'session-1',
      rcaText: '# RCA draft',
    });
    expect(result.current.error).toBeNull();
  });
});
