import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext, useState } from "react";

import { useNavigation } from "@/hooks/useNavigation";
import { useRetryTrigger } from "@/hooks/useRetryTrigger";
import type { AgentConversationMessage } from "@/services/agent/agentChat";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { callRcaAnalysisAgent } from "@/services/rcaAnalysisAgent";
import { commitCauseMapSnapshot, resetCauseMap } from "@/stores/causeMapStore";
import type { AssetSummary } from "@/types/asset";

const defaultDependencies = {
	useCogniteSdk,
	useNavigation,
	callRcaAnalysisAgent,
	commitCauseMapSnapshot,
	resetCauseMap,
};

export type RCAAgentContextType = typeof defaultDependencies;

export const RCAAgentContext =
	createContext<RCAAgentContextType>(defaultDependencies);

interface UseRCAAgentResult {
	rcaText: string | null;
	conversation: AgentConversationMessage[] | null;
	isLoading: boolean;
	progressMessage: string | null;
	error: Error | null;
	retry: () => void;
	rcaAgentRunning: boolean;
}

function toError(err: unknown): Error {
	return err instanceof Error ? err : new Error(String(err));
}

export function useRCAAgent(
	selectedAsset: AssetSummary | null,
	evidence: ParsedEvidence | undefined,
	problemDescription: string,
	deferAgent = false,
	refreshKey = 0
): UseRCAAgentResult {
	const {
		useCogniteSdk: useSdk,
		useNavigation: useNav,
		callRcaAnalysisAgent: callAgent,
		commitCauseMapSnapshot: commitSnapshot,
		resetCauseMap: resetMap,
	} = useContext(RCAAgentContext);
	const sdk = useSdk();
	const { rcaCache, cacheRCA, activeSessionKey } = useNav();

	const sessionKey = activeSessionKey ?? undefined;
	const cachedRCA = sessionKey ? rcaCache[sessionKey] : undefined;

	const [retryKey, retry] = useRetryTrigger();
	const [progress, setProgress] = useState<{
		runKey: string;
		message: string | null;
	}>({ runKey: "", message: null });

	const runKey = selectedAsset
		? `${sessionKey ?? "no-session"}:${retryKey}:${refreshKey}:${selectedAsset.space}:${selectedAsset.externalId}:${problemDescription}`
		: null;

	const useCached = Boolean(cachedRCA && retryKey === 0);
	const enabled = Boolean(
		selectedAsset && evidence && !deferAgent && !useCached && sdk && runKey
	);

	const query = useQuery({
		queryKey: ["rca", runKey],
		queryFn: async ({ signal }) => {
			if (!sdk || !selectedAsset || !evidence || !runKey) {
				throw new Error("Missing RCA agent inputs");
			}
			resetMap();
			setProgress({ runKey, message: null });
			const result = await callAgent(
				sdk,
				{
					assetSpace: selectedAsset.space,
					assetExternalId: selectedAsset.externalId,
					assetName: selectedAsset.name,
					problemDescription,
					evidence,
				},
				(message) => {
					if (signal.aborted) return;
					setProgress({ runKey, message: message || null });
				},
				signal
			);
			if (!signal.aborted && sessionKey) {
				commitSnapshot(sessionKey);
				if (result.text) {
					cacheRCA(sessionKey, result.text);
				}
			}
			return result;
		},
		enabled,
		staleTime: Number.POSITIVE_INFINITY,
		retry: false,
	});

	const hasInputs = Boolean(selectedAsset && evidence);
	const waitingForSdk = hasInputs && !deferAgent && !useCached && !sdk;
	const isRunning = enabled && (query.isPending || query.isFetching);
	const activeProgress = progress.runKey === runKey ? progress.message : null;

	return {
		rcaText: !hasInputs
			? null
			: deferAgent
				? (cachedRCA ?? null)
				: useCached
					? (cachedRCA ?? null)
					: waitingForSdk
						? null
						: (query.data?.text ?? null),
		conversation:
			!hasInputs || deferAgent || waitingForSdk
				? null
				: (query.data?.conversation ?? null),
		isLoading: waitingForSdk || isRunning,
		progressMessage: waitingForSdk
			? "Connecting to agent…"
			: isRunning
				? (activeProgress ?? "Agent performing root cause analysis…")
				: null,
		error: enabled && query.error ? toError(query.error) : null,
		retry,
		rcaAgentRunning: isRunning,
	};
}
