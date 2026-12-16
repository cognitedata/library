import {
	createContext,
	useCallback,
	useContext,
	useLayoutEffect,
	useState,
} from "react";

import { useAskAtlasPaia } from "@/hooks/useAskAtlasPaia";
import { useCauseMapStore } from "@/hooks/useCauseMapStore";
import { useCuratedSessionEvidence } from "@/hooks/useCuratedSessionEvidence";
import { useApplyEntryMode, useHydrateOnce } from "@/hooks/useEntryMode";
import { useNavigation } from "@/hooks/useNavigation";
import { useRCAAgent } from "@/hooks/useRCAAgent";
import { setRcaPaiaResourceContext } from "@/services/rcaPaiaResourceState";
import { getCauseMapInspectionSnapshot } from "@/stores/causeMapStore";

const defaultDependencies = {
	useNavigation,
	useCuratedSessionEvidence,
	useRCAAgent,
	useAskAtlasPaia,
	useCauseMapStore,
	getCauseMapInspectionSnapshot,
	setRcaPaiaResourceContext,
};

export type RCAAnalysisViewModelContextType = typeof defaultDependencies;

export const RCAAnalysisViewModelContext =
	createContext<RCAAnalysisViewModelContextType>(defaultDependencies);

export function useRCAAnalysisViewModel() {
	const {
		useNavigation: useNav,
		useCuratedSessionEvidence: useCuratedEvidence,
		useRCAAgent: useRca,
		useAskAtlasPaia: useAskAtlas,
		useCauseMapStore: useCauseMap,
		getCauseMapInspectionSnapshot: getInspectionSnapshot,
		setRcaPaiaResourceContext: setPaiaContext,
	} = useContext(RCAAnalysisViewModelContext);
	const {
		navigate,
		activeFlow,
		selectedAsset,
		problemDescription,
		rcaCache,
		cacheRCA,
		rcaEntryMode,
		clearRcaEntryMode,
		loadEvidenceFromStore,
		loadRcaFromStore,
		clearRcaLayerFromStore,
	} = useNav();

	const {
		sessionKey,
		rawEvidence,
		curatedEvidence: evidence,
		sourceRefInstances,
		relatedAssets,
	} = useCuratedEvidence();

	const memoryCachedRca = sessionKey ? rcaCache[sessionKey] : undefined;

	const isApplyingEntryMode = Boolean(rcaEntryMode);
	const [isHydratingEvidence, setIsHydratingEvidence] = useState(false);
	const [rcaRefreshKey, setRcaRefreshKey] = useState(0);
	const [entryModeHandledKey, setEntryModeHandledKey] = useState<string | null>(
		null
	);

	const handleClearRcaEntryMode = useCallback(() => {
		if (sessionKey) setEntryModeHandledKey(sessionKey);
		clearRcaEntryMode();
	}, [sessionKey, clearRcaEntryMode]);

	useHydrateOnce({
		enabled: activeFlow === "investigation" && !rawEvidence && !rcaEntryMode,
		sessionKey,
		load: loadEvidenceFromStore,
		onStart: () => setIsHydratingEvidence(true),
		onComplete: () => setIsHydratingEvidence(false),
	});

	useApplyEntryMode({
		enabled: activeFlow === "investigation" && Boolean(sessionKey),
		mode: rcaEntryMode,
		onUseCached: loadRcaFromStore,
		onRunFresh: clearRcaLayerFromStore,
		onAfterRunFresh: () => setRcaRefreshKey((key) => key + 1),
		clearMode: handleClearRcaEntryMode,
		clearOnlyIfActive: true,
	});

	useHydrateOnce({
		enabled:
			activeFlow === "investigation" &&
			!rcaEntryMode &&
			!memoryCachedRca &&
			entryModeHandledKey !== sessionKey,
		sessionKey,
		load: loadRcaFromStore,
	});

	const deferRcaAgent = isApplyingEntryMode;
	const showCachedRcaLoading =
		isApplyingEntryMode && rcaEntryMode === "use-cached";

	const {
		rcaText,
		conversation,
		isLoading,
		progressMessage,
		error,
		retry,
		rcaAgentRunning,
	} = useRca(
		selectedAsset,
		evidence,
		problemDescription,
		deferRcaAgent,
		rcaRefreshKey
	);

	const {
		canAskAtlas,
		isOpening: isAskAtlasOpening,
		error: askAtlasError,
		openAskAtlas,
		clearError: clearAskAtlasError,
	} = useAskAtlas();

	useLayoutEffect(() => {
		const draftText = rcaText?.trim();
		if (!sessionKey || !draftText) {
			return;
		}

		if (memoryCachedRca?.trim() !== draftText) {
			cacheRCA(sessionKey, draftText);
		}

		setPaiaContext({ sessionKey, rcaText: draftText });
	}, [sessionKey, rcaText, memoryCachedRca, cacheRCA, setPaiaContext]);

	const handleExportReport = useCallback(() => {
		const draftText = rcaText?.trim();
		if (sessionKey && draftText) {
			cacheRCA(sessionKey, draftText);
		}
		navigate("report-generation");
	}, [sessionKey, rcaText, cacheRCA, navigate]);

	const askAtlasReady = Boolean(sessionKey && rcaText?.trim());

	const handleAskAtlas = useCallback(async () => {
		if (!askAtlasReady || !sessionKey || !rcaText?.trim()) {
			return;
		}

		clearAskAtlasError();
		try {
			await openAskAtlas({ sessionKey, rcaText });
		} catch {
			// Error state is stored on the hook for inline display.
		}
	}, [askAtlasReady, sessionKey, rcaText, openAskAtlas, clearAskAtlasError]);

	const handleRcaRetry = useCallback(() => {
		if (activeFlow === "investigation") {
			void clearRcaLayerFromStore().then(() => retry());
			return;
		}
		retry();
	}, [activeFlow, clearRcaLayerFromStore, retry]);

	const navigateToIncident = useCallback(() => {
		navigate("incident");
	}, [navigate]);

	const navigateToDataRetrieval = useCallback(() => {
		navigate("data-retrieval");
	}, [navigate]);

	const { levels: causeMapLevels } = useCauseMap();
	const inspectionLevels = getInspectionSnapshot(sessionKey ?? undefined);

	const hasActiveInvestigation =
		activeFlow === "investigation" && Boolean(selectedAsset);
	const showSidePanels = isLoading || showCachedRcaLoading || !error;

	return {
		hasActiveInvestigation,
		isHydratingEvidence,
		hasRawEvidence: Boolean(rawEvidence),
		sessionKey,
		rcaText,
		conversation,
		isLoading,
		showCachedRcaLoading,
		progressMessage,
		error,
		retry,
		rcaAgentRunning,
		canAskAtlas,
		isAskAtlasOpening,
		askAtlasError,
		askAtlasReady,
		sourceRefInstances,
		relatedAssets,
		causeMapLevels,
		inspectionLevels,
		showSidePanels,
		handleExportReport,
		handleAskAtlas,
		handleRcaRetry,
		navigateToIncident,
		navigateToDataRetrieval,
	};
}
