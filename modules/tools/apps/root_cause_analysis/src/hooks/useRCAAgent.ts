import { useCogniteSdk } from "@cognite/app-sdk/react";
import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useReducer,
	useRef,
} from "react";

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

interface AgentRunState {
	runKey: string;
	rcaText: string | null;
	conversation: AgentConversationMessage[] | null;
	progressMessage: string | null;
	error: Error | null;
	finished: boolean;
}

type AgentRunAction =
	| { type: "PROGRESS"; runKey: string; message: string }
	| {
			type: "SUCCESS";
			runKey: string;
			text: string;
			conversation: AgentConversationMessage[];
	  }
	| { type: "FAIL"; runKey: string; error: Error }
	| { type: "FINISH"; runKey: string };

const IDLE_VIEW: Omit<UseRCAAgentResult, "retry"> = {
	rcaText: null,
	conversation: null,
	isLoading: false,
	progressMessage: null,
	error: null,
	rcaAgentRunning: false,
};

function toError(err: unknown): Error {
	return err instanceof Error ? err : new Error(String(err));
}

function createFreshRunState(runKey: string): AgentRunState {
	return {
		runKey,
		rcaText: null,
		conversation: null,
		progressMessage: null,
		error: null,
		finished: false,
	};
}

function agentRunReducer(
	state: AgentRunState,
	action: AgentRunAction
): AgentRunState {
	switch (action.type) {
		case "PROGRESS":
			if (state.finished && state.runKey !== action.runKey) {
				return state;
			}
			return {
				...state,
				runKey: action.runKey,
				progressMessage: action.message || null,
			};
		case "SUCCESS":
			return {
				runKey: action.runKey,
				rcaText: action.text,
				conversation: action.conversation,
				progressMessage: null,
				error: null,
				finished: false,
			};
		case "FAIL":
			return {
				runKey: action.runKey,
				rcaText: null,
				conversation: null,
				progressMessage: null,
				error: action.error,
				finished: false,
			};
		case "FINISH":
			if (state.runKey !== action.runKey) {
				return state;
			}
			return { ...state, finished: true };
		default:
			return state;
	}
}

function buildRunKey(
	sessionKey: string | undefined,
	retryKey: number,
	selectedAsset: AssetSummary,
	problemDescription: string
): string {
	return `${sessionKey ?? "no-session"}:${retryKey}:${selectedAsset.space}:${selectedAsset.externalId}:${problemDescription}`;
}

function resolveRcaAgentView(
	selectedAsset: AssetSummary | null,
	evidence: ParsedEvidence | undefined,
	problemDescription: string,
	deferAgent: boolean,
	cachedRCA: string | undefined,
	retryKey: number,
	sdk: unknown,
	sessionKey: string | undefined,
	runState: AgentRunState
): Omit<UseRCAAgentResult, "retry"> {
	if (!selectedAsset || !evidence) {
		return IDLE_VIEW;
	}

	if (deferAgent) {
		return {
			rcaText: cachedRCA ?? null,
			conversation: null,
			isLoading: false,
			progressMessage: null,
			error: null,
			rcaAgentRunning: false,
		};
	}

	if (cachedRCA && retryKey === 0) {
		const runKey = buildRunKey(
			sessionKey,
			retryKey,
			selectedAsset,
			problemDescription
		);
		const activeRun =
			runState.runKey === runKey ? runState : createFreshRunState(runKey);

		return {
			rcaText: cachedRCA,
			conversation: activeRun.conversation,
			isLoading: false,
			progressMessage: null,
			error: null,
			rcaAgentRunning: false,
		};
	}

	if (!sdk) {
		return {
			rcaText: null,
			conversation: null,
			isLoading: true,
			progressMessage: "Connecting to agent…",
			error: null,
			rcaAgentRunning: false,
		};
	}

	const runKey = buildRunKey(
		sessionKey,
		retryKey,
		selectedAsset,
		problemDescription
	);
	const activeRun =
		runState.runKey === runKey ? runState : createFreshRunState(runKey);

	return {
		rcaText: activeRun.rcaText,
		conversation: activeRun.conversation,
		isLoading: !activeRun.finished,
		progressMessage:
			activeRun.progressMessage ?? "Agent performing root cause analysis…",
		error: activeRun.error,
		rcaAgentRunning: !activeRun.finished,
	};
}

export function useRCAAgent(
	selectedAsset: AssetSummary | null,
	evidence: ParsedEvidence | undefined,
	problemDescription: string,
	deferAgent = false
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

	const [runState, dispatch] = useReducer(
		agentRunReducer,
		createFreshRunState("")
	);
	const [retryKey, retry] = useRetryTrigger();
	const abortRef = useRef<AbortController | null>(null);
	const lastCompletedRunKeyRef = useRef<string | null>(null);

	const shouldRunAgent = Boolean(
		selectedAsset &&
			evidence &&
			!deferAgent &&
			!(cachedRCA && retryKey === 0) &&
			sdk
	);

	useEffect(() => {
		if (!shouldRunAgent || !selectedAsset || !evidence || !sdk) {
			return;
		}

		const currentRunKey = buildRunKey(
			sessionKey,
			retryKey,
			selectedAsset,
			problemDescription
		);
		if (lastCompletedRunKeyRef.current === currentRunKey) {
			return;
		}

		abortRef.current?.abort();
		const abort = new AbortController();
		abortRef.current = abort;
		resetMap();

		let rcaSucceeded = false;
		let succeededText: string | undefined;

		callAgent(
			sdk,
			{
				assetSpace: selectedAsset.space,
				assetExternalId: selectedAsset.externalId,
				assetName: selectedAsset.name,
				problemDescription,
				evidence,
			},
			(message) => {
				if (abort.signal.aborted) return;
				dispatch({ type: "PROGRESS", runKey: currentRunKey, message });
			},
			abort.signal
		)
			.then((result) => {
				if (abort.signal.aborted) return;
				dispatch({
					type: "SUCCESS",
					runKey: currentRunKey,
					text: result.text,
					conversation: result.conversation,
				});
				succeededText = result.text;
				rcaSucceeded = true;
			})
			.catch((err: unknown) => {
				if (abort.signal.aborted) return;
				dispatch({ type: "FAIL", runKey: currentRunKey, error: toError(err) });
			})
			.finally(() => {
				if (abort.signal.aborted) return;
				lastCompletedRunKeyRef.current = currentRunKey;
				dispatch({ type: "FINISH", runKey: currentRunKey });
				if (rcaSucceeded && sessionKey) {
					commitSnapshot(sessionKey);
					if (succeededText) {
						cacheRCA(sessionKey, succeededText);
					}
				}
			});

		return () => {
			abort.abort();
		};
	}, [
		shouldRunAgent,
		selectedAsset,
		evidence,
		sessionKey,
		sdk,
		retryKey,
		cacheRCA,
		problemDescription,
		callAgent,
		commitSnapshot,
		resetMap,
	]);

	const retryRCA = useCallback(() => {
		retry();
	}, [retry]);

	const view = resolveRcaAgentView(
		selectedAsset,
		evidence,
		problemDescription,
		deferAgent,
		cachedRCA,
		retryKey,
		sdk,
		sessionKey,
		runState
	);

	useEffect(() => {
		const draftText = view.rcaText?.trim();
		if (!sessionKey || !draftText) return;
		if (cachedRCA?.trim() === draftText) return;
		cacheRCA(sessionKey, draftText);
	}, [sessionKey, view.rcaText, cachedRCA, cacheRCA]);

	return {
		...view,
		retry: retryRCA,
	};
}
