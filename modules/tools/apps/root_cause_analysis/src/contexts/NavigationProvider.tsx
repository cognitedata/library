import {
	type ReactNode,
	useCallback,
	useEffect,
	useMemo,
	useReducer,
	useRef,
} from "react";

import {
	INITIAL_NAVIGATION_STATE,
	navigationReducer,
	PAGES_AUTO_HYDRATING_FROM_IDB,
	shouldAutoHydrateSnapshot,
} from "@/contexts/navigationReducer";
import { useNavigationPersistenceActions } from "@/contexts/useNavigationPersistenceActions";
import {
	type EvidenceEntryMode,
	NavigationContext,
	type NavigationContextType,
	type RcaEntryMode,
	type StartInvestigationFlowOptions,
} from "@/hooks/useNavigation";
import { useNavigationSessionPersistence } from "@/hooks/useNavigationSessionPersistence";
import {
	buildSessionInput,
	resolveActiveSessionKey,
} from "@/services/investigationNavigation";
import type { PersistedNavigationSnapshot } from "@/services/navigationSessionStore";
import type { Page } from "@/types/navigation";
import type { StartingPointData } from "@/types/startingPoint";
import type { EvidenceKind } from "@/utils/curateEvidence";

export function NavigationProvider({ children }: { children: ReactNode }) {
	const [state, dispatch] = useReducer(
		navigationReducer,
		INITIAL_NAVIGATION_STATE
	);
	const {
		currentPage,
		activeFlow,
		startingPoint,
		investigationEvidenceCache,
		removedFromEvidence,
		rcaCache,
		evidenceEntryMode,
		rcaEntryMode,
	} = state;

	const selectedAsset = startingPoint?.asset ?? null;
	const problemDescription = startingPoint?.problemDescription ?? "";

	const sessionInput = useMemo(
		() => buildSessionInput(startingPoint),
		[startingPoint]
	);

	const activeSessionKey = useMemo(
		() => resolveActiveSessionKey(startingPoint),
		[startingPoint]
	);

	const removedFromEvidenceRef = useRef(removedFromEvidence);
	const investigationEvidenceCacheRef = useRef(investigationEvidenceCache);

	useEffect(() => {
		removedFromEvidenceRef.current = removedFromEvidence;
		investigationEvidenceCacheRef.current = investigationEvidenceCache;
	}, [removedFromEvidence, investigationEvidenceCache]);

	const {
		setInvestigationEvidence,
		removeEvidenceItems,
		restoreEvidenceItems,
		appendInvestigationEvidenceItem,
		cacheRCA,
		fetchStoredSession,
		loadEvidenceFromStore,
		loadRcaFromStore,
		clearSessionLayers,
		clearEvidenceAndRcaLayersFromStore,
		clearRcaLayerFromStore,
	} = useNavigationPersistenceActions({
		activeSessionKey,
		sessionInput,
		investigationEvidenceCacheRef,
		removedFromEvidenceRef,
		dispatch,
	});

	const navigate = useCallback((page: Page) => {
		dispatch({ type: "navigate", page });
	}, []);

	const isEvidenceRemoved = useCallback(
		(sessionKey: string, kind: EvidenceKind, itemKey: string) => {
			return removedFromEvidence[sessionKey]?.[kind].includes(itemKey) ?? false;
		},
		[removedFromEvidence]
	);

	const shouldAutoHydrateFromRestoreRef = useRef<string | null>(null);

	const applyPersistedNavigationSnapshot = useCallback(
		(snapshot: PersistedNavigationSnapshot) => {
			dispatch({ type: "applyPersistedSnapshot", snapshot });
			shouldAutoHydrateFromRestoreRef.current = shouldAutoHydrateSnapshot(
				snapshot
			)
				? resolveActiveSessionKey(snapshot.startingPoint)
				: null;
		},
		[]
	);

	const persistedNavigationState = useMemo(
		() => ({ currentPage, activeFlow, startingPoint }),
		[currentPage, activeFlow, startingPoint]
	);

	const { clearSession: clearNavigationSession } =
		useNavigationSessionPersistence({
			state: persistedNavigationState,
			applySnapshot: applyPersistedNavigationSnapshot,
		});

	useEffect(() => {
		const pendingSessionKey = shouldAutoHydrateFromRestoreRef.current;
		if (!pendingSessionKey) return;
		if (
			activeFlow !== "investigation" ||
			activeSessionKey !== pendingSessionKey ||
			!PAGES_AUTO_HYDRATING_FROM_IDB.has(currentPage)
		) {
			return;
		}

		shouldAutoHydrateFromRestoreRef.current = null;
		const page = currentPage;
		void (async () => {
			await loadEvidenceFromStore();
			if (page === "analysis-rca" || page === "report-generation") {
				await loadRcaFromStore();
			}
		})();
	}, [
		activeFlow,
		activeSessionKey,
		currentPage,
		loadEvidenceFromStore,
		loadRcaFromStore,
	]);

	const beginDataRetrieval = useCallback((mode: EvidenceEntryMode) => {
		dispatch({ type: "beginDataRetrieval", mode });
	}, []);

	const clearEvidenceEntryMode = useCallback(() => {
		dispatch({ type: "clearEvidenceEntryMode" });
	}, []);

	const beginRcaAnalysis = useCallback((mode: RcaEntryMode) => {
		dispatch({ type: "beginRcaAnalysis", mode });
	}, []);

	const clearRcaEntryMode = useCallback(() => {
		dispatch({ type: "clearRcaEntryMode" });
	}, []);

	const resetFlow = useCallback(() => {
		if (activeSessionKey) {
			void clearSessionLayers(activeSessionKey);
		}
		clearNavigationSession();
		dispatch({ type: "resetFlow" });
	}, [activeSessionKey, clearNavigationSession, clearSessionLayers]);

	const updateStartingPoint = useCallback(
		async (next: StartingPointData) => {
			const nextSessionKey = resolveActiveSessionKey(next);
			if (activeSessionKey && activeSessionKey !== nextSessionKey) {
				await clearSessionLayers(activeSessionKey);
			}
			dispatch({ type: "setStartingPoint", startingPoint: next });
		},
		[activeSessionKey, clearSessionLayers]
	);

	const startInvestigationFlow = useCallback(
		({ startingPoint: next }: StartInvestigationFlowOptions) => {
			dispatch({ type: "startInvestigationFlow", startingPoint: next });
		},
		[]
	);

	const value = useMemo<NavigationContextType>(
		() => ({
			currentPage,
			navigate,
			activeFlow,
			startingPoint,
			problemDescription,
			selectedAsset,
			activeSessionKey,
			sessionInput,
			investigationEvidenceCache,
			removedFromEvidence,
			rcaCache,
			evidenceEntryMode,
			rcaEntryMode,
			startInvestigationFlow,
			setInvestigationEvidence,
			appendInvestigationEvidenceItem,
			removeEvidenceItems,
			restoreEvidenceItems,
			isEvidenceRemoved,
			cacheRCA,
			resetFlow,
			updateStartingPoint,
			fetchStoredSession,
			loadEvidenceFromStore,
			loadRcaFromStore,
			clearEvidenceAndRcaLayers: clearEvidenceAndRcaLayersFromStore,
			clearRcaLayerFromStore,
			beginDataRetrieval,
			clearEvidenceEntryMode,
			beginRcaAnalysis,
			clearRcaEntryMode,
		}),
		[
			currentPage,
			navigate,
			activeFlow,
			startingPoint,
			problemDescription,
			selectedAsset,
			activeSessionKey,
			sessionInput,
			investigationEvidenceCache,
			removedFromEvidence,
			rcaCache,
			evidenceEntryMode,
			rcaEntryMode,
			startInvestigationFlow,
			setInvestigationEvidence,
			appendInvestigationEvidenceItem,
			removeEvidenceItems,
			restoreEvidenceItems,
			isEvidenceRemoved,
			cacheRCA,
			resetFlow,
			updateStartingPoint,
			fetchStoredSession,
			loadEvidenceFromStore,
			loadRcaFromStore,
			clearEvidenceAndRcaLayersFromStore,
			clearRcaLayerFromStore,
			beginDataRetrieval,
			clearEvidenceEntryMode,
			beginRcaAnalysis,
			clearRcaEntryMode,
		]
	);

	return (
		<NavigationContext.Provider value={value}>
			{children}
		</NavigationContext.Provider>
	);
}
