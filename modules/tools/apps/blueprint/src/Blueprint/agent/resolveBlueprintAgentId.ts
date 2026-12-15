import { getAppConfig } from "@/app-config";

export type ApplicationAgentSettings = {
  agentExternalId?: string;
};

/** Blueprint agent externalId from the installed config node (or explicit override). */
export function resolveBlueprintAgentId(application?: ApplicationAgentSettings): string {
  const overrideId = application?.agentExternalId?.trim();
  if (overrideId) return overrideId;
  if (application && "agentExternalId" in application) return "";
  return getAppConfig().agent.externalId.trim();
}
