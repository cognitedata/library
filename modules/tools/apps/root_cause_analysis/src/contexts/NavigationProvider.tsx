import { type ReactNode, useEffect, useMemo, useReducer, useRef } from "react";

import {
	INITIAL_NAVIGATION_STATE,
	navigationReducer,
} from "@/contexts/navigationReducer";
import { useNavigationPersistenceActions } from "@/contexts/useNavigationPersistenceActions";
import { useAutoHydrateFromRestore } from "@/hooks/useAutoHydrateFromRestore";
import {
	NavigationContext,
	type NavigationContextType,
} from "@/hooks/useNavigation";
import { useNavigationActions } from "@/hooks/useNavigationActions";
import {
	buildSessionInput,
	resolveActiveSessionKey,
} from "@/services/investigationNavigation";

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

	const { clearNavigationSession } = useAutoHydrateFromRestore({
		currentPage,
		activeFlow,
		startingPoint,
		activeSessionKey,
		dispatch,
		loadEvidenceFromStore,
		loadRcaFromStore,
	});

	const navigationActions = useNavigationActions({
		activeSessionKey,
		removedFromEvidence,
		dispatch,
		clearSessionLayers,
		clearNavigationSession,
	});

	const value = useMemo<NavigationContextType>(
		() => ({
			...state,
			problemDescription,
			selectedAsset,
			activeSessionKey,
			sessionInput,
			setInvestigationEvidence,
			appendInvestigationEvidenceItem,
			removeEvidenceItems,
			restoreEvidenceItems,
			cacheRCA,
			fetchStoredSession,
			loadEvidenceFromStore,
			loadRcaFromStore,
			clearEvidenceAndRcaLayers: clearEvidenceAndRcaLayersFromStore,
			clearRcaLayerFromStore,
			...navigationActions,
		}),
		[
			state,
			problemDescription,
			selectedAsset,
			activeSessionKey,
			sessionInput,
			setInvestigationEvidence,
			appendInvestigationEvidenceItem,
			removeEvidenceItems,
			restoreEvidenceItems,
			cacheRCA,
			fetchStoredSession,
			loadEvidenceFromStore,
			loadRcaFromStore,
			clearEvidenceAndRcaLayersFromStore,
			clearRcaLayerFromStore,
			navigationActions,
		]
	);

	return (
		<NavigationContext.Provider value={value}>
			{children}
		</NavigationContext.Provider>
	);
}
