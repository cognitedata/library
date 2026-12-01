import { createAgentServer, registerAgentServer, type HostAppAPI } from '@cognite/app-sdk';

import { RCA_AGENT_SERVER_URI } from '@/services/rcaAgentConstants';
import { buildRcaAgentResources } from '@/services/rcaAgentResources';

type RegisterRcaAgentServerDeps = {
  createServer: typeof createAgentServer;
  registerServer: typeof registerAgentServer;
  buildResources: typeof buildRcaAgentResources;
};

const defaultDeps: RegisterRcaAgentServerDeps = {
  createServer: createAgentServer,
  registerServer: registerAgentServer,
  buildResources: buildRcaAgentResources,
};

let activeRegistration: {
  api: HostAppAPI;
  promise: Promise<void>;
} | null = null;

function clearActiveRegistration(api: HostAppAPI): void {
  if (activeRegistration?.api === api) {
    activeRegistration = null;
  }
}

export async function unregisterRcaAgentServer(api: HostAppAPI): Promise<void> {
  const registration = activeRegistration?.api === api ? activeRegistration : null;
  if (!registration) {
    return;
  }

  await registration.promise.catch(() => undefined);
  clearActiveRegistration(api);
  await api.unregisterAgentServer(RCA_AGENT_SERVER_URI);
}

export async function registerRcaAgentServer(
  api: HostAppAPI,
  overrides?: Partial<RegisterRcaAgentServerDeps>,
): Promise<void> {
  const { createServer, registerServer, buildResources } = { ...defaultDeps, ...overrides };

  if (activeRegistration?.api === api) {
    await activeRegistration.promise;
    return;
  }

  const server = createServer({
    uri: RCA_AGENT_SERVER_URI,
    actions: [],
    resources: buildResources(),
  });

  const promise = registerServer(api, server);
  activeRegistration = { api, promise };

  try {
    await promise;
  } catch (error) {
    clearActiveRegistration(api);
    throw error;
  }
}
