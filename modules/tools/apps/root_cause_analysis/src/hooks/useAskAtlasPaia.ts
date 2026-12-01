import { useCallback, useState } from 'react';

import { useHostAppApi } from '@/hooks/useHostAppApi';
import { openAskAtlasPaia, type OpenAskAtlasPaiaParams } from '@/services/openAskAtlasPaia';

type UseAskAtlasPaiaDeps = {
  openAskAtlas: typeof openAskAtlasPaia;
};

const defaultDeps: UseAskAtlasPaiaDeps = {
  openAskAtlas: openAskAtlasPaia,
};

export interface UseAskAtlasPaiaResult {
  canAskAtlas: boolean;
  isOpening: boolean;
  error: Error | null;
  openAskAtlas: (params: OpenAskAtlasPaiaParams) => Promise<void>;
  clearError: () => void;
}

export function useAskAtlasPaia(overrides?: Partial<UseAskAtlasPaiaDeps>): UseAskAtlasPaiaResult {
  const { openAskAtlas } = { ...defaultDeps, ...overrides };
  const api = useHostAppApi();
  const [isOpening, setIsOpening] = useState(false);
  const [error, setError] = useState<Error | null>(null);

  const handleOpenAskAtlas = useCallback(
    async (params: OpenAskAtlasPaiaParams) => {
      if (!api) {
        const unavailableError = new Error(
          'Ask Atlas is only available when this app is running inside Fusion.',
        );
        setError(unavailableError);
        throw unavailableError;
      }

      setIsOpening(true);
      setError(null);

      try {
        await openAskAtlas(api, params);
      } catch (err: unknown) {
        const nextError = err instanceof Error ? err : new Error(String(err));
        setError(nextError);
        throw nextError;
      } finally {
        setIsOpening(false);
      }
    },
    [api, openAskAtlas],
  );

  const clearError = useCallback(() => {
    setError(null);
  }, []);

  return {
    canAskAtlas: api !== null,
    isOpening,
    error,
    openAskAtlas: handleOpenAskAtlas,
    clearError,
  };
}
