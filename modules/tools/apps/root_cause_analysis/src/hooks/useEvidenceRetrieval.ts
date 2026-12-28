import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext, useMemo, useState } from "react";

import { resolveAppConfig } from "@/app-config/load";
import type { AgentConversationMessage } from "@/services/agent/agentChat";
import {
	callEvidenceRetrievalAgent,
	type EvidenceRetrievalContext as EvidenceRetrievalAgentContext,
	type EvidenceRetrievalAgentResult,
} from "@/services/evidenceRetrievalAgent";

const defaultDependencies = {
	useCogniteSdk,
	callEvidenceRetrievalAgent,
};

export type EvidenceRetrievalContextType = typeof defaultDependencies;

export const EvidenceRetrievalContext =
	createContext<EvidenceRetrievalContextType>(defaultDependencies);

export interface UseEvidenceRetrievalOptions {
	enabled?: boolean;
	/** Bumps the React Query cache key so a prior agent result is not reused (e.g. run-fresh). */
	refreshKey?: number;
}

export interface UseEvidenceRetrievalResult {
	data: EvidenceRetrievalAgentResult | undefined;
	conversation: AgentConversationMessage[] | null;
	isLoading: boolean;
	isFetching: boolean;
	error: Error | null;
	refetch: ReturnType<
		typeof useQuery<EvidenceRetrievalAgentResult, Error>
	>["refetch"];
}

export function useEvidenceRetrieval(
	context: EvidenceRetrievalAgentContext | null,
	options?: UseEvidenceRetrievalOptions
): UseEvidenceRetrievalResult {
	const { useCogniteSdk: useSdk, callEvidenceRetrievalAgent: callAgent } =
		useContext(EvidenceRetrievalContext);
	const sdk = useSdk();
	const enabled = options?.enabled !== false;
	const refreshKey = options?.refreshKey ?? 0;
	const [retainedConversation, setRetainedConversation] = useState<
		AgentConversationMessage[] | null
	>(null);

	const queryKey = useMemo(
		() =>
			context
				? [
						"evidence-retrieval",
						context.assetSpace,
						context.assetExternalId,
						context.problemDescription,
						refreshKey,
					]
				: ["evidence-retrieval", "idle"],
		[context, refreshKey]
	);

	const query = useQuery<EvidenceRetrievalAgentResult, Error>({
		queryKey,
		queryFn: async ({ signal }) => {
			if (!sdk) throw new Error("CogniteClient not available");
			if (!context) throw new Error("Evidence retrieval context is required");
			return callAgent(sdk, context, undefined, signal);
		},
		enabled: enabled && Boolean(sdk && context),
		staleTime: resolveAppConfig().limits.agentResultStaleTimeMs,
		retry: false,
	});

	// see https://react.dev/learn/you-might-not-need-an-effect#adjusting-some-state-when-a-prop-changes
	const queryConversation = query.data?.conversation;
	const [prevQueryConversation, setPrevQueryConversation] =
		useState(queryConversation);

	if (queryConversation !== prevQueryConversation) {
		setPrevQueryConversation(queryConversation);
		if (queryConversation?.length) {
			setRetainedConversation(queryConversation);
		}
	}

	const isActive = enabled && Boolean(context);

	const conversation = isActive
		? query.isLoading
			? null
			: queryConversation?.length
				? queryConversation
				: null
		: retainedConversation;

	return {
		data: query.data,
		conversation,
		isLoading: query.isLoading,
		isFetching: query.isFetching,
		error: query.error,
		refetch: query.refetch,
	};
}
