/**
 * React Query hooks for CDF agent management.
 * Provides agent listing, auto-creation, and update mutations via the service container.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useSDK } from "@/utils/react";
import { useServices } from "../contexts/ServiceContext";
import type { AgentUpdateParams } from "../services/agentsService";

/** Query key of the agents list; exported so callers outside this module can invalidate it. */
export const AGENTS_QUERY_KEY = ["work-order-classifier", "agents"] as const;

const QUERY_KEY = {
	agents: AGENTS_QUERY_KEY,
	supportedModels: ["work-order-classifier", "supported-models"] as const,
	supportedRuntimes: ["work-order-classifier", "supported-runtimes"] as const,
};

/**
 * Fetches all agents available in the current CDF project.
 */
export function useAgentsList() {
	const { sdk } = useSDK();
	const { agents } = useServices();

	return useQuery({
		queryKey: QUERY_KEY.agents,
		queryFn: () => agents.listAgents(),
		enabled: !!sdk,
		staleTime: 5 * 60 * 1000,
	});
}

/**
 * Fetches the list of supported language model names.
 */
export function useSupportedModels() {
	const { sdk } = useSDK();
	const { agents } = useServices();

	return useQuery({
		queryKey: QUERY_KEY.supportedModels,
		queryFn: () => agents.getSupportedModelNames(),
		enabled: !!sdk,
		staleTime: 10 * 60 * 1000,
	});
}

/**
 * Fetches the list of available agent runtime versions from the availability API,
 * with a fallback to the known public versions.
 */
export function useSupportedRuntimeVersions() {
	const { sdk } = useSDK();
	const { agents } = useServices();

	return useQuery({
		queryKey: QUERY_KEY.supportedRuntimes,
		queryFn: () => agents.getSupportedRuntimeVersions(),
		enabled: !!sdk,
		staleTime: 10 * 60 * 1000,
	});
}

/**
 * Checks that the default Work Order Classifier Helper agent exists in CDF.
 * Never creates it: rejects when the agent is missing (it is deployed by the
 * Toolkit module). Returns the agent externalId on success.
 *
 * @example
 * ```tsx
 * const { mutate: ensureAgent, isPending } = useEnsureDefaultAgent();
 * useEffect(() => { ensureAgent(); }, [ensureAgent]);
 * ```
 */
export function useEnsureDefaultAgent() {
	const { agents } = useServices();
	const queryClient = useQueryClient();

	return useMutation({
		mutationFn: () => agents.ensureDefaultAgent(),
		onSuccess: () => {
			queryClient.invalidateQueries({ queryKey: QUERY_KEY.agents });
		},
	});
}

/**
 * Updates an existing agent by merging provided fields over its current config.
 * Invalidates the agents list cache on success.
 *
 * @example
 * ```tsx
 * const { mutate: updateAgent } = useUpdateAgent();
 * updateAgent({ externalId: "my-agent", params: { instructions: "New instructions" } });
 * ```
 */
export function useUpdateAgent() {
	const { agents } = useServices();
	const queryClient = useQueryClient();

	return useMutation({
		mutationFn: ({
			externalId,
			params,
		}: {
			externalId: string;
			params: AgentUpdateParams;
		}) => agents.updateAgent(externalId, params),
		onSuccess: () => {
			queryClient.invalidateQueries({ queryKey: QUERY_KEY.agents });
		},
	});
}
