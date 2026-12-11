import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext } from "react";

import { resolveAppConfig } from "@/app-config/load";
import { checkAgentAvailability } from "@/services/agent/agentAvailabilityService";

const defaultDependencies = {
	useCogniteSdk,
	checkAgentAvailability,
};

export type AgentAvailabilityContextType = typeof defaultDependencies;

export const AgentAvailabilityContext =
	createContext<AgentAvailabilityContextType>(defaultDependencies);

export function useAgentAvailability() {
	const { useCogniteSdk: useSdk, checkAgentAvailability: checkAvailability } =
		useContext(AgentAvailabilityContext);
	const sdk = useSdk();

	return useQuery({
		queryKey: ["agent-availability", sdk?.project],
		queryFn: async () => {
			if (!sdk) throw new Error("CogniteClient not available");
			return checkAvailability(sdk);
		},
		enabled: Boolean(sdk),
		staleTime: resolveAppConfig().limits.agentResultStaleTimeMs,
		retry: false,
	});
}
