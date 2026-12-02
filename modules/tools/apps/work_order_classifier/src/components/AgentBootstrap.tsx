/**
 * Runs once (and again on manual retry) after the SDK is ready and checks that the
 * default Work Order Classifier Helper agent, deployed by the Toolkit module, exists in CDF.
 * Writes the outcome into AgentBootstrapContext so the Agent tab can display it.
 * Returns null – purely a side-effect component.
 */

import { useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef } from "react";
import { useAgentBootstrapStatus } from "@/contexts/AgentBootstrapContext";
import { useServices } from "@/contexts/ServiceContext";
import { AGENTS_QUERY_KEY } from "@/hooks/useAgents";
import { useSDK } from "@/utils/react";

export function AgentBootstrap() {
	const { sdk } = useSDK();
	const queryClient = useQueryClient();
	const { agents } = useServices();
	const { update, retryToken } = useAgentBootstrapStatus();
	const hasInitialized = useRef(false);

	// biome-ignore lint/correctness/useExhaustiveDependencies: retryToken triggers reset intentionally without being read in the body
	useEffect(() => {
		if (!sdk) return;
		// retryToken changing resets hasInitialized so a fresh attempt is allowed
		hasInitialized.current = false;
	}, [retryToken, sdk]);

	// biome-ignore lint/correctness/useExhaustiveDependencies: retryToken triggers re-run intentionally without being read in the body
	useEffect(() => {
		if (!sdk || hasInitialized.current) return;
		hasInitialized.current = true;
		let cancelled = false;

		update({
			status: "checking",
			message: "Checking agent status…",
			timestamp: new Date(),
		});

		agents
			.ensureDefaultAgent()
			.then(({ externalId }) => {
				if (cancelled) return;
				void queryClient.invalidateQueries({ queryKey: AGENTS_QUERY_KEY });
				update({
					status: "exists",
					message: "Agent already exists in CDF.",
					timestamp: new Date(),
					agentExternalId: externalId,
				});
			})
			.catch((err) => {
				if (!cancelled) {
					const message = err instanceof Error ? err.message : "Unknown error";
					console.error(
						"[AgentBootstrap] Failed to ensure default agent:",
						err
					);
					update({
						status: "error",
						message: `Failed to set up agent: ${message}`,
						timestamp: new Date(),
					});
					hasInitialized.current = false;
				}
			});

		return () => {
			cancelled = true;
			hasInitialized.current = false;
		};
	}, [sdk, agents, update, retryToken, queryClient]);

	return null;
}
