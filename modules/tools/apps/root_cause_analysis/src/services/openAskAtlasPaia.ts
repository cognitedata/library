import type { HostAppAPI } from '@cognite/app-sdk';

import { appAgents } from '@/config/appAgents';
import { buildRcaPaiaVisibleSeedMessage } from '@/services/rcaPaiaContext';
import { setRcaPaiaResourceContext } from '@/services/rcaPaiaResourceState';
import {
  isPaiaSeededForInvestigation,
  markPaiaSeededForInvestigation,
} from '@/services/rcaPaiaSession';
import { registerRcaAgentServer } from '@/services/registerRcaAgentServer';

export interface OpenAskAtlasPaiaParams {
  sessionKey: string;
  rcaText: string;
}

type OpenAskAtlasPaiaDeps = {
  getRcaAnalysisAgentId: () => string;
  isSeeded: (sessionKey: string) => boolean;
  markSeeded: (sessionKey: string) => void;
  buildVisibleSeedMessage: () => string;
  syncResourceContext: (params: OpenAskAtlasPaiaParams) => void;
  ensureAgentServerRegistered: (api: HostAppAPI) => Promise<void>;
};

const defaultDeps: OpenAskAtlasPaiaDeps = {
  getRcaAnalysisAgentId: () => appAgents.rcaAnalysisId,
  isSeeded: isPaiaSeededForInvestigation,
  markSeeded: markPaiaSeededForInvestigation,
  buildVisibleSeedMessage: buildRcaPaiaVisibleSeedMessage,
  syncResourceContext: ({ sessionKey, rcaText }) => {
    setRcaPaiaResourceContext({ sessionKey, rcaText });
  },
  ensureAgentServerRegistered: registerRcaAgentServer,
};

export async function openAskAtlasPaia(
  api: HostAppAPI,
  params: OpenAskAtlasPaiaParams,
  overrides?: Partial<OpenAskAtlasPaiaDeps>,
): Promise<void> {
  const {
    getRcaAnalysisAgentId,
    isSeeded,
    markSeeded,
    buildVisibleSeedMessage,
    syncResourceContext,
    ensureAgentServerRegistered,
  } = {
    ...defaultDeps,
    ...overrides,
  };

  const sessionKey = params.sessionKey.trim();
  const rcaText = params.rcaText.trim();

  if (!sessionKey) {
    throw new Error('Investigation session is required to open Ask Atlas.');
  }
  if (!rcaText) {
    throw new Error('RCA report text is required to open Ask Atlas.');
  }

  syncResourceContext({ sessionKey, rcaText });
  await ensureAgentServerRegistered(api);

  const agentExternalId = getRcaAnalysisAgentId();

  await api.sendAgentLayoutMode({
    mode: 'sidebar',
    agentExternalId,
  });

  if (!isSeeded(sessionKey)) {
    await api.sendAgentMessage({
      message: buildVisibleSeedMessage(),
      newSession: true,
    });
    markSeeded(sessionKey);
  }
}
