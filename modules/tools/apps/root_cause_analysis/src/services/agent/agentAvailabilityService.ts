import type { CogniteClient } from '@cognite/sdk';
import { CogniteError } from '@cognite/sdk';

import { appAgents } from '@/config/appAgents';
import { authenticatedPost } from '@/services/cdfHttp';

export const AGENTS_API_VERSION = 'beta';

export type AgentAvailabilityIssue =
  | { kind: 'config'; message: string }
  | { kind: 'missing'; agentIds: string[] }
  | { kind: 'request'; message: string };

export interface AgentAvailabilityStatus {
  ok: boolean;
  issues: AgentAvailabilityIssue[];
}

export interface AgentAvailabilityService {
  checkAvailability(client: CogniteClient): Promise<AgentAvailabilityStatus>;
}

function resolveConfiguredAgentIds(): { ids: string[]; configError: string | null } {
  try {
    return {
      ids: [appAgents.dataRetrievalId, appAgents.rcaAnalysisId],
      configError: null,
    };
  } catch (err) {
    return {
      ids: [],
      configError: err instanceof Error ? err.message : String(err),
    };
  }
}

export class ApiAgentAvailabilityService implements AgentAvailabilityService {
  async checkAvailability(client: CogniteClient): Promise<AgentAvailabilityStatus> {
    const { ids, configError } = resolveConfiguredAgentIds();
    if (configError) {
      return { ok: false, issues: [{ kind: 'config', message: configError }] };
    }

    let payload: { items?: Array<{ externalId?: string }> };
    try {
      const response = await authenticatedPost<{ items?: Array<{ externalId?: string }> }>(
        client,
        `/api/v1/projects/${client.project}/ai/agents/byids`,
        {
          data: {
            items: ids.map((externalId) => ({ externalId })),
          },
          headers: {
            'cdf-version': AGENTS_API_VERSION,
          },
        },
      );
      payload = response.data;
    } catch (err) {
      const status = err instanceof CogniteError ? err.status : undefined;
      const message = err instanceof Error ? err.message : String(err);
      const deployHint =
        status === 404 || status === 422
          ? ' Deploy toolkit agents to this CDF project (see README).'
          : '';
      const permissionHint =
        status === 401 || status === 403
          ? ' Confirm your user has agents:read and agents:run on the configured RCA agents (see SETUP-INSTRUCTIONS.md).'
          : '';
      return {
        ok: false,
        issues: [
          {
            kind: 'request',
            message: `Agent lookup failed${status ? `: ${status}` : ''} - ${message}${deployHint}${permissionHint}`,
          },
        ],
      };
    }

    const found = new Set(
      (payload.items ?? [])
        .map((item) => item.externalId)
        .filter((externalId): externalId is string => typeof externalId === 'string'),
    );
    const missing = ids.filter((id) => !found.has(id));

    if (missing.length > 0) {
      return {
        ok: false,
        issues: [{ kind: 'missing', agentIds: missing }],
      };
    }

    return { ok: true, issues: [] };
  }
}

const defaultService = new ApiAgentAvailabilityService();

type AgentAvailabilityDeps = { service: AgentAvailabilityService };

const defaultDeps: AgentAvailabilityDeps = {
  service: defaultService,
};

export async function checkAgentAvailability(
  client: CogniteClient,
  overrides?: Partial<AgentAvailabilityDeps>,
): Promise<AgentAvailabilityStatus> {
  const { service } = { ...defaultDeps, ...overrides };
  return service.checkAvailability(client);
}
