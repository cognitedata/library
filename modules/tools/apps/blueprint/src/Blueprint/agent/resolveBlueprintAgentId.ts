import { createLogger } from "@/utils/logger";

const log = createLogger("resolveBlueprintAgentId");

export type ApplicationAgentSettings = {
  blueprintAgentId?: string;
  agentExternalId?: string;
  defaultAgentIds?: string[];
};

/** Blueprint agent session (reports, rule AI, Fusion Atlas). Prefers `blueprintAgentId`. */
export function resolveBlueprintAgentId(application: ApplicationAgentSettings): string {
  const blueprintId = application.blueprintAgentId?.trim();
  if (blueprintId) return blueprintId;
  const agentId = application.agentExternalId?.trim();
  if (agentId) return agentId;
  const fb = application.defaultAgentIds?.[0]?.trim();
  if (fb) {
    log.warn("agentExternalId missing in app.json; using application.defaultAgentIds[0]");
    return fb;
  }
  return "";
}
