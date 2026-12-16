import {
  AgentAvailabilityContext,
  type AgentAvailabilityContextValue,
  type BlueprintAgentStatus,
} from "@/Blueprint/agent/agent-availability-context";
import { checkBlueprintAgentAvailable } from "@/Blueprint/agent/checkBlueprintAgentAvailable";
import { resolveBlueprintAgentId } from "@/Blueprint/agent/resolveBlueprintAgentId";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useMemo } from "react";

/** Checks once per session whether the Blueprint agent is usable; AI features stay hidden until it is. */
export function AgentAvailabilityProvider({
  children,
}: {
  children: ReactNode;
}) {
  const { client } = useServiceContext();
  const { application, isLoading: isConfigLoading = false } = useAppConfig();
  const configuredAgentId = useMemo(() => resolveBlueprintAgentId(application), [application]);

  const { data: available = false, isPending } = useQuery({
    queryKey: ["blueprint-agent-available", client.project, configuredAgentId],
    queryFn: () => checkBlueprintAgentAvailable(client, configuredAgentId),
    enabled: Boolean(configuredAgentId) && !isConfigLoading,
    staleTime: Number.POSITIVE_INFINITY,
    retry: 2,
  });

  const value = useMemo<AgentAvailabilityContextValue>(() => {
    let status: BlueprintAgentStatus;
    if (isConfigLoading) {
      status = "checking";
    } else if (!configuredAgentId) {
      status = "unavailable";
    } else if (isPending) {
      status = "checking";
    } else if (available) {
      status = "available";
    } else {
      status = "unavailable";
    }

    return {
      agentId: status === "available" ? configuredAgentId : "",
      status,
    };
  }, [isConfigLoading, configuredAgentId, isPending, available]);

  return (
    <AgentAvailabilityContext.Provider value={value}>{children}</AgentAvailabilityContext.Provider>
  );
}
