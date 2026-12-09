import { useCogniteSdk } from "@cognite/app-sdk/react";
import { type ReactNode, useEffect, useMemo, useReducer, useRef } from "react";

import {
	INITIAL_NAVIGATION_STATE,
	navigationReducer,
	PAGES_AUTO_HYDRATING_FROM_IDB,
	shouldAutoHydrateSnapshot,
} from "@/contexts/navigationReducer";
import { useNavigationPersistenceActions } from "@/contexts/useNavigationPersistenceActions";
import {
	NavigationContext,
	type NavigationContextType,
} from "@/hooks/useNavigation";
import { useNavigationActions } from "@/hooks/useNavigationActions";
import { useNavigationSessionPersistence } from "@/hooks/useNavigationSessionPersistence";
import {
	buildSessionInput,
	resolveActiveSessionKey,
} from "@/services/investigationNavigation";
import {
	buildNavigationSessionStorageKey,
	loadNavigationSnapshot,
} from "@/services/navigationSessionStore";
import appJson from "../../app.json";

export function NavigationProvider({ children }: { children: ReactNode }) {
	const sdk = useCogniteSdk();
	const storageKey = buildNavigationSessionStorageKey(
		sdk?.project,
		(appJson as { externalId?: string }).externalId
	);

	const pendingAutoHydrateRef = useRef<string | null>(null);
	const [state, dispatch] = useReducer(navigationReducer, storageKey, (key) => {
		const snapshot = key ? loadNavigationSnapshot(key) : null;
		if (!snapshot) return INITIAL_NAVIGATION_STATE;
		if (shouldAutoHydrateSnapshot(snapshot)) {
			pendingAutoHydrateRef.current = resolveActiveSessionKey(
				snapshot.startingPoint
			);
		}
		return navigationReducer(INITIAL_NAVIGATION_STATE, {
			type: "applyPersistedSnapshot",
			snapshot,
		});
	});
	const {
		currentPage,
		activeFlow,
		startingPoint,
		investigationEvidenceCache,
		removedFromEvidence,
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

	const persistence = useNavigationPersistenceActions({
		activeSessionKey,
		sessionInput,
		investigationEvidenceCacheRef,
		removedFromEvidenceRef,
		dispatch,
	});

	const persistedNavigationState = useMemo(
		() => ({ currentPage, activeFlow, startingPoint }),
		[currentPage, activeFlow, startingPoint]
	);

	const { clearSession: clearNavigationSession } =
		useNavigationSessionPersistence({ state: persistedNavigationState });

	const { clearSessionLayers, loadEvidenceFromStore, loadRcaFromStore } =
		persistence;
	useEffect(() => {
		const pendingSessionKey = pendingAutoHydrateRef.current;
		if (
			!pendingSessionKey ||
			activeFlow !== "investigation" ||
			activeSessionKey !== pendingSessionKey ||
			!PAGES_AUTO_HYDRATING_FROM_IDB.has(currentPage)
		) {
			return;
		}

		pendingAutoHydrateRef.current = null;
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

	const navigationActions = useNavigationActions({
		activeSessionKey,
		removedFromEvidence,
		dispatch,
		clearSessionLayers,
		clearNavigationSession,
	});

	const value = useMemo<NavigationContextType>(() => {
		const { clearSessionLayers: _clearSessionLayers, ...persistenceActions } =
			persistence;
		return {
			...state,
			problemDescription,
			selectedAsset,
			activeSessionKey,
			sessionInput,
			...persistenceActions,
			...navigationActions,
		};
	}, [
		state,
		problemDescription,
		selectedAsset,
		activeSessionKey,
		sessionInput,
		persistence,
		navigationActions,
	]);

	return (
		<NavigationContext.Provider value={value}>
			{children}
		</NavigationContext.Provider>
	);
}
