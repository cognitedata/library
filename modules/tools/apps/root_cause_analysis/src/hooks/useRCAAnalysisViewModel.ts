import {
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
} from "react";

import { useAskAtlasPaia } from "@/hooks/useAskAtlasPaia";
import { useCauseMapStore } from "@/hooks/useCauseMapStore";
import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { useOnValueChange } from "@/hooks/useOnValueChange";
import { useRCAAgent } from "@/hooks/useRCAAgent";
import {
	createEmptyParsedEvidence,
	rcaSourceRefAssetsFromEvidence,
	rcaSourceRefInstancesFromEvidence,
} from "@/services/dataRetrievalTypes";
import { setRcaPaiaResourceContext } from "@/services/rcaPaiaResourceState";
import { getCauseMapInspectionSnapshot } from "@/stores/causeMapStore";
import { getCuratedEvidenceForCache } from "@/utils/curateEvidence";

export function useRCAAnalysisViewModel() {
	const {
		navigate,
		activeFlow,
		selectedAsset,
		problemDescription,
		investigationEvidenceCache,
		removedFromEvidence,
		rcaCache,
		cacheRCA,
		rcaEntryMode,
		clearRcaEntryMode,
		loadEvidenceFromStore,
		loadRcaFromStore,
		clearRcaLayerFromStore,
	} = useNavigation();

	const sessionKey = useInvestigationSessionKey();
	const rawEvidence = sessionKey
		? investigationEvidenceCache[sessionKey]
		: undefined;
	const evidence = useMemo(() => {
		if (!sessionKey || !rawEvidence) return undefined;
		return getCuratedEvidenceForCache(
			sessionKey,
			rawEvidence,
			removedFromEvidence
		);
	}, [sessionKey, rawEvidence, removedFromEvidence]);

	const memoryCachedRca = sessionKey ? rcaCache[sessionKey] : undefined;

	const isApplyingEntryMode = Boolean(rcaEntryMode);
	const silentHydrateAttemptedRef = useRef(false);
	const evidenceHydrateAttemptedRef = useRef(false);
	const [isHydratingEvidence, setIsHydratingEvidence] = useState(false);

	useOnValueChange(sessionKey, () => {
		evidenceHydrateAttemptedRef.current = false;
		silentHydrateAttemptedRef.current = false;
	});

	useEffect(() => {
		if (
			activeFlow !== "investigation" ||
			!sessionKey ||
			rawEvidence ||
			rcaEntryMode
		) {
			return;
		}
		if (evidenceHydrateAttemptedRef.current) {
			return;
		}

		evidenceHydrateAttemptedRef.current = true;
		let cancelled = false;
		setIsHydratingEvidence(true);

		void (async () => {
			try {
				await loadEvidenceFromStore();
			} finally {
				if (!cancelled) {
					setIsHydratingEvidence(false);
				}
			}
		})();

		return () => {
			cancelled = true;
			setIsHydratingEvidence(false);
		};
	}, [
		activeFlow,
		sessionKey,
		rawEvidence,
		rcaEntryMode,
		loadEvidenceFromStore,
	]);

	useEffect(() => {
		if (activeFlow !== "investigation" || !sessionKey) return;

		if (rcaEntryMode) {
			silentHydrateAttemptedRef.current = true;
			const useCached = rcaEntryMode === "use-cached";

			let cancelled = false;
			void (async () => {
				try {
					if (useCached) {
						await loadRcaFromStore();
					} else {
						await clearRcaLayerFromStore();
					}
				} finally {
					if (!cancelled) {
						clearRcaEntryMode();
					}
				}
			})();

			return () => {
				cancelled = true;
			};
		}

		if (memoryCachedRca || silentHydrateAttemptedRef.current) {
			return;
		}

		silentHydrateAttemptedRef.current = true;
		void loadRcaFromStore();
	}, [
		activeFlow,
		sessionKey,
		rcaEntryMode,
		memoryCachedRca,
		loadRcaFromStore,
		clearRcaLayerFromStore,
		clearRcaEntryMode,
	]);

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
	} = useRCAAgent(selectedAsset, evidence, problemDescription, deferRcaAgent);

	const {
		canAskAtlas,
		isOpening: isAskAtlasOpening,
		error: askAtlasError,
		openAskAtlas,
		clearError: clearAskAtlasError,
	} = useAskAtlasPaia();

	useLayoutEffect(() => {
		const draftText = rcaText?.trim();
		if (!sessionKey || !draftText) {
			return;
		}

		if (memoryCachedRca?.trim() !== draftText) {
			cacheRCA(sessionKey, draftText);
		}

		setRcaPaiaResourceContext({ sessionKey, rcaText: draftText });
	}, [sessionKey, rcaText, memoryCachedRca, cacheRCA]);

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

	const sourceRefInstances = useMemo(
		() => (evidence ? rcaSourceRefInstancesFromEvidence(evidence) : {}),
		[evidence]
	);

	const relatedAssets = useMemo(
		() =>
			rcaSourceRefAssetsFromEvidence(
				evidence ?? createEmptyParsedEvidence(),
				selectedAsset
			),
		[evidence, selectedAsset]
	);

	const { levels: causeMapLevels } = useCauseMapStore();
	const inspectionLevels = getCauseMapInspectionSnapshot(
		sessionKey ?? undefined
	);

	const hasActiveInvestigation =
		activeFlow === "investigation" && Boolean(selectedAsset);
	const showSidePanels =
		isLoading || showCachedRcaLoading || (!isLoading && !error);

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
