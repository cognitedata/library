import appJson from '../../app.json';

export const REQUIRED_AGENT_SLOTS = ['dataRetrieval', 'rcaAnalysis'] as const;

export type AgentSlot = (typeof REQUIRED_AGENT_SLOTS)[number];

type DefaultAgentIds = Partial<Record<AgentSlot, string>>;

function readDefaultAgentIds(): DefaultAgentIds {
  const ids = (appJson as { application?: { defaultAgentIds?: DefaultAgentIds } }).application
    ?.defaultAgentIds;
  return ids ?? {};
}

function resolveAgentId(slot: AgentSlot): string {
  const configured = readDefaultAgentIds()[slot]?.trim();

  if (!configured) {
    throw new Error(
      `Missing agent ID for slot "${slot}". Set application.defaultAgentIds.${slot} in app.json.`,
    );
  }

  return configured;
}

export const appAgents = {
  get dataRetrievalId(): string {
    return resolveAgentId('dataRetrieval');
  },
  get rcaAnalysisId(): string {
    return resolveAgentId('rcaAnalysis');
  },
};
