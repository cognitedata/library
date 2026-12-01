import { connectToHostApp, type HostAppAPI } from '@cognite/app-sdk';
import { useEffect, useState } from 'react';

const HOST_APPLICATION_NAME = 'root-cause-analysis';

type UseHostAppDeps = {
  connectToHostApp: typeof connectToHostApp;
};

const defaultDeps: UseHostAppDeps = {
  connectToHostApp,
};

export function useHostApp(overrides?: Partial<UseHostAppDeps>): HostAppAPI | null {
  const { connectToHostApp: connect } = { ...defaultDeps, ...overrides };
  const [api, setApi] = useState<HostAppAPI | null>(null);

  useEffect(() => {
    let cancelled = false;

    connect({ applicationName: HOST_APPLICATION_NAME })
      .then(({ api: resolvedApi }) => {
        if (!cancelled) {
          setApi(() => resolvedApi);
        }
      })
      .catch(() => {
        if (!cancelled) {
          setApi(null);
        }
      });

    return () => {
      cancelled = true;
    };
  }, [connect]);

  return api;
}
