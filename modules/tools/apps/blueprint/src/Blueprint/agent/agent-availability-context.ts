import { resolveBlueprintAgentId } from "@/Blueprint/agent/resolveBlueprintAgentId";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { createContext, useContext } from "react";

export type BlueprintAgentStatus = "checking" | "available" | "unavailable";

export type AgentAvailabilityContextValue = {
  agentId: string;
  status: BlueprintAgentStatus;
};

/** Agent availability status and ID when usable. Stable module for HMR. */
export const AgentAvailabilityContext = createContext<AgentAvailabilityContextValue | undefined>(
  undefined
);

/**
 * Blueprint agent ID, or "" while availability is unknown or the agent cannot be used
 * (Atlas disabled, agent not deployed, no access). Every AI entry point gates on this.
 * Outside AgentAvailabilityProvider (tests, stories) this is the app.json value.
 */
export function useBlueprintAgentId(): string {
  const context = useContext(AgentAvailabilityContext);
  const { application } = useAppConfig();
  return context ? context.agentId : resolveBlueprintAgentId(application);
}

/**
 * Blueprint agent availability status: "checking" while checking, "available" when usable,
 * or "unavailable" when not configured, disabled, or failed.
 * Outside AgentAvailabilityProvider (tests, stories) this is "available" if app.json has an ID,
 * otherwise "unavailable".
 */
export function useBlueprintAgentStatus(): BlueprintAgentStatus {
  const context = useContext(AgentAvailabilityContext);
  const { application } = useAppConfig();
  if (context) {
    return context.status;
  }
  const fallbackId = resolveBlueprintAgentId(application);
  return fallbackId ? "available" : "unavailable";
}
