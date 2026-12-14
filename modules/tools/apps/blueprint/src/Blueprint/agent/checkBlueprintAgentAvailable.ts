import { CDF_API_VERSION } from "@/utils/api";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

const log = createLogger("checkBlueprintAgentAvailable");

/**
 * 403: Atlas agents are not enabled for the project, or the user lacks agentsAcl.
 * 404: the agents API is not available on this cluster.
 */
const UNAVAILABLE_STATUSES = new Set([403, 404]);

/**
 * True when the Blueprint agent exists and the current user can read it.
 * Throws on transient failures so the caller can retry.
 */
export async function checkBlueprintAgentAvailable(
  client: CogniteClient,
  agentId: string
): Promise<boolean> {
  if (!agentId) return false;
  try {
    const res = await client.post<{ items?: Array<{ externalId?: string }> }>(
      `api/v1/projects/${client.project}/ai/agents/byids`,
      {
        headers: { "cdf-version": CDF_API_VERSION },
        data: { items: [{ externalId: agentId }], ignoreUnknownIds: true },
      }
    );
    const found = (res.data.items ?? []).some((agent) => agent.externalId === agentId);
    if (!found) log.info(`Agent "${agentId}" not found; AI features hidden`);
    return found;
  } catch (error) {
    const status = (error as { status?: number }).status;
    if (status !== undefined && UNAVAILABLE_STATUSES.has(status)) {
      log.info(`Agents API returned ${status}; AI features hidden`);
      return false;
    }
    throw error;
  }
}
