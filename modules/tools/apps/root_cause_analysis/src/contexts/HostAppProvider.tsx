import type { ReactNode } from 'react';
import { useEffect } from 'react';

import { HostAppContext } from '@/contexts/hostAppContext';
import { useHostApp } from '@/hooks/useHostApp';
import { unregisterRcaAgentServer } from '@/services/registerRcaAgentServer';

export function HostAppProvider({ children }: { children: ReactNode }) {
  const api = useHostApp();

  useEffect(() => {
    if (!api) {
      return;
    }

    return () => {
      void unregisterRcaAgentServer(api).catch((err: unknown) => {
        console.warn('[rca-paia] unregisterAgentServer failed:', err);
      });
    };
  }, [api]);

  return <HostAppContext.Provider value={api}>{children}</HostAppContext.Provider>;
}
