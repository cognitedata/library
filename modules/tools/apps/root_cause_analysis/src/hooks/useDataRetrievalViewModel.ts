import { useCogniteSdk } from "@cognite/app-sdk/react";
import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useMemo,
	useState,
} from "react";

import type { EvidenceTab } from "@/components/evidence/EvidenceWorkbench";
import { useAgentAvailability } from "@/hooks/useAgentAvailability";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useEvidenceRetrieval } from "@/hooks/useEvidenceRetrieval";
import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { enrichEvidence } from "@/services/enrichEvidence";
import { getCuratedEvidenceForCache } from "@/utils/curateEvidence";

const defaultDependencies = {
	useNavigation,
	useEvidencePreview,
	useCogniteSdk,
	useAgentAvailability,
	useInvestigationSessionKey,
	useEvidenceRetrieval,
	enrichEvidence,
};

export type DataRetrievalViewModelContextType = typeof defaultDependencies;

export const DataRetrievalViewModelContext =
	createContext<DataRetrievalViewModelContextType>(defaultDependencies);

function dataRetrievalLoadingMessage(
	isHydratingCachedEvidence: boolean,
	isSilentHydrating: boolean
): string {
	if (isHydratingCachedEvidence || isSilentHydrating) {
		return "Loading saved evidence…";
	}
	return "Running data retrieval agent…";
}

export function useDataRetrievalViewModel() {
	const {
		useNavigation: useNav,
		useEvidencePreview: usePreview,
		useCogniteSdk: useSdk,
		useAgentAvailability: useAvailability,
		useInvestigationSessionKey: useSessionKey,
		useEvidenceRetrieval: useRetrieval,
		enrichEvidence: enrichEvidenceFn,
	} = useContext(DataRetrievalViewModelContext);
	const {
		activeFlow,
		startingPoint,
		selectedAsset,
		problemDescription,
		navigate,
		setInvestigationEvidence,
		removedFromEvidence,
		investigationEvidenceCache,
		evidenceEntryMode,
		clearEvidenceEntryMode,
		loadEvidenceFromStore,
		clearEvidenceAndRcaLayers,
	} = useNav();
	const { preview } = usePreview();
	const sdk = useSdk();
	const {
		data: agentAvailability,
		isError: isAgentAvailabilityError,
		error: agentAvailabilityQueryError,
		isFetching: isCheckingAgents,
		refetch: refetchAgentAvailability,
	} = useAvailability();
	const [activeTab, setActiveTab] = useState<EvidenceTab>("files");
	const [showRemovedByScope, setShowRemovedByScope] = useState<
		Record<string, Partial<Record<EvidenceTab, boolean>>>
	>({});
	const [evidenceRefreshKey, setEvidenceRefreshKey] = useState(0);

	const isHydratingCachedEvidence = evidenceEntryMode === "use-cached";
	const isPreparingFreshRun = evidenceEntryMode === "run-fresh";
	const sessionKey = useSessionKey();
	const memoryCached = sessionKey
		? investigationEvidenceCache[sessionKey]
		: undefined;
	const [silentHydrateCompletedKey, setSilentHydrateCompletedKey] = useState<
		string | null
	>(null);
	const isSilentHydrating = Boolean(
		activeFlow === "investigation" &&
			sessionKey &&
			!evidenceEntryMode &&
			!memoryCached &&
			silentHydrateCompletedKey !== sessionKey
	);

	useEffect(() => {
		if (activeFlow !== "investigation" || !evidenceEntryMode) return;

		const useCached = evidenceEntryMode === "use-cached";

		let cancelled = false;
		void (async () => {
			try {
				if (useCached) {
					await loadEvidenceFromStore();
				} else {
					await clearEvidenceAndRcaLayers();
					if (!cancelled) {
						if (sessionKey) setSilentHydrateCompletedKey(sessionKey);
						setEvidenceRefreshKey((key) => key + 1);
					}
				}
			} finally {
				clearEvidenceEntryMode();
			}
		})();

		return () => {
			cancelled = true;
		};
	}, [
		activeFlow,
		evidenceEntryMode,
		sessionKey,
		clearEvidenceEntryMode,
		loadEvidenceFromStore,
		clearEvidenceAndRcaLayers,
	]);

	useEffect(() => {
		if (!isSilentHydrating || !sessionKey) return;

		let cancelled = false;
		void (async () => {
			try {
				await loadEvidenceFromStore();
			} finally {
				if (!cancelled) {
					setSilentHydrateCompletedKey(sessionKey);
				}
			}
		})();

		return () => {
			cancelled = true;
		};
	}, [isSilentHydrating, sessionKey, loadEvidenceFromStore]);

	const retrievalContext = useMemo(() => {
		if (!selectedAsset) return null;
		return {
			assetSpace: selectedAsset.space,
			assetExternalId: selectedAsset.externalId,
			problemDescription,
		};
	}, [selectedAsset, problemDescription]);

	const skipAgentFetch = Boolean(
		memoryCached ||
			isHydratingCachedEvidence ||
			isPreparingFreshRun ||
			isSilentHydrating
	);
	const shouldRunAgent = Boolean(retrievalContext) && !skipAgentFetch;
	const agentsUnavailable =
		isAgentAvailabilityError ||
		(agentAvailability != null && !agentAvailability.ok);

	const {
		data: retrievalResult,
		conversation: agentConversation,
		isLoading,
		error,
		refetch,
		isFetching,
	} = useRetrieval(skipAgentFetch ? null : retrievalContext, {
		enabled: !skipAgentFetch && !agentsUnavailable,
		refreshKey: evidenceRefreshKey,
	});

	const data = retrievalResult?.evidence;

	// A refresh re-runs enrichment even when the refetched data is structurally identical.
	const enrichmentRequest = useMemo(
		() =>
			data && sessionKey && sdk
				? { data, sessionKey, sdk, refreshKey: evidenceRefreshKey }
				: null,
		[data, sessionKey, sdk, evidenceRefreshKey]
	);

	useEffect(() => {
		if (!enrichmentRequest) return;
		const { data: evidence, sessionKey: key, sdk: client } = enrichmentRequest;

		let cancelled = false;
		void enrichEvidenceFn(client, evidence)
			.then((enriched) => {
				if (!cancelled) {
					setInvestigationEvidence(key, enriched);
				}
			})
			.catch((enrichmentError: unknown) => {
				if (!cancelled) {
					console.error("Failed to enrich investigation evidence", {
						sessionKey: key,
						error: enrichmentError,
					});
				}
			});

		return () => {
			cancelled = true;
		};
	}, [enrichmentRequest, enrichEvidenceFn, setInvestigationEvidence]);

	const hasActiveInvestigation =
		activeFlow === "investigation" &&
		Boolean(selectedAsset) &&
		Boolean(sessionKey);

	const displayEvidence = sessionKey
		? (investigationEvidenceCache[sessionKey] ?? data)
		: undefined;
	const curated =
		sessionKey && displayEvidence
			? getCuratedEvidenceForCache(
					sessionKey,
					displayEvidence,
					removedFromEvidence
				)
			: null;
	const curationScope = `${sessionKey ?? ""}:${evidenceRefreshKey}`;
	const showRemovedByTab = showRemovedByScope[curationScope] ?? {};
	const showRemoved = showRemovedByTab[activeTab] ?? false;

	const isLoadingEvidence =
		!agentsUnavailable &&
		(isHydratingCachedEvidence ||
			isPreparingFreshRun ||
			isSilentHydrating ||
			(isLoading && !memoryCached && !displayEvidence));
	const loadingMessage = dataRetrievalLoadingMessage(
		isHydratingCachedEvidence,
		isSilentHydrating
	);
	const agentRetrievalIncomplete =
		shouldRunAgent &&
		!agentsUnavailable &&
		!isLoadingEvidence &&
		!error &&
		!displayEvidence &&
		!isFetching;
	const showRcaAction = Boolean(
		!isLoadingEvidence && !error && !agentsUnavailable && displayEvidence
	);

	const navigateToIncident = useCallback(() => {
		navigate("incident");
	}, [navigate]);

	const onShowRemovedChange = useCallback(
		(nextShowRemoved: boolean) => {
			setShowRemovedByScope((current) => ({
				[curationScope]: {
					...current[curationScope],
					[activeTab]: nextShowRemoved,
				},
			}));
		},
		[curationScope, activeTab]
	);

	const onRetryAgentAvailability = useCallback(() => {
		void refetchAgentAvailability();
	}, [refetchAgentAvailability]);

	const onRetryRetrieval = useCallback(() => {
		void refetch();
	}, [refetch]);

	return {
		hasActiveInvestigation,
		selectedAsset,
		problemDescription,
		startingPoint,
		sessionKey,
		hasPreview: Boolean(preview),
		activeTab,
		onActiveTabChange: setActiveTab,
		showRemoved,
		onShowRemovedChange,
		displayEvidence,
		curated,
		agentConversation,
		isLoadingEvidence,
		loadingMessage,
		agentsUnavailable,
		agentAvailabilityIssues: agentAvailability?.issues ?? [],
		agentAvailabilityErrorMessage: isAgentAvailabilityError
			? agentAvailabilityQueryError?.message
			: undefined,
		isCheckingAgents,
		error,
		isFetching,
		agentRetrievalIncomplete,
		showRcaAction,
		navigateToIncident,
		onRetryAgentAvailability,
		onRetryRetrieval,
	};
}
