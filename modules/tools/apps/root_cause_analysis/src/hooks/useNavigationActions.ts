import { type Dispatch, useCallback, useMemo } from "react";

import type { NavigationAction } from "@/contexts/navigationReducer";
import type {
	EvidenceEntryMode,
	RcaEntryMode,
	StartInvestigationFlowOptions,
} from "@/hooks/useNavigation";
import { resolveActiveSessionKey } from "@/services/investigationNavigation";
import type { Page } from "@/types/navigation";
import type { StartingPointData } from "@/types/startingPoint";
import type { EvidenceKind, RemovedEvidence } from "@/utils/curateEvidence";

interface UseNavigationActionsParams {
	activeSessionKey: string | null;
	removedFromEvidence: Record<string, RemovedEvidence>;
	dispatch: Dispatch<NavigationAction>;
	clearSessionLayers: (sessionKey: string) => Promise<void>;
	clearNavigationSession: () => void;
}

export function useNavigationActions({
	activeSessionKey,
	removedFromEvidence,
	dispatch,
	clearSessionLayers,
	clearNavigationSession,
}: UseNavigationActionsParams) {
	const navigate = useCallback(
		(page: Page) => {
			dispatch({ type: "navigate", page });
		},
		[dispatch]
	);

	const isEvidenceRemoved = useCallback(
		(sessionKey: string, kind: EvidenceKind, itemKey: string) => {
			return removedFromEvidence[sessionKey]?.[kind].includes(itemKey) ?? false;
		},
		[removedFromEvidence]
	);

	const beginDataRetrieval = useCallback(
		(mode: EvidenceEntryMode) => {
			dispatch({ type: "beginDataRetrieval", mode });
		},
		[dispatch]
	);

	const clearEvidenceEntryMode = useCallback(() => {
		dispatch({ type: "clearEvidenceEntryMode" });
	}, [dispatch]);

	const beginRcaAnalysis = useCallback(
		(mode: RcaEntryMode) => {
			dispatch({ type: "beginRcaAnalysis", mode });
		},
		[dispatch]
	);

	const clearRcaEntryMode = useCallback(() => {
		dispatch({ type: "clearRcaEntryMode" });
	}, [dispatch]);

	const resetFlow = useCallback(() => {
		if (activeSessionKey) {
			void clearSessionLayers(activeSessionKey);
		}
		clearNavigationSession();
		dispatch({ type: "resetFlow" });
	}, [activeSessionKey, clearNavigationSession, clearSessionLayers, dispatch]);

	const updateStartingPoint = useCallback(
		async (next: StartingPointData) => {
			const nextSessionKey = resolveActiveSessionKey(next);
			if (activeSessionKey && activeSessionKey !== nextSessionKey) {
				await clearSessionLayers(activeSessionKey);
			}
			dispatch({ type: "setStartingPoint", startingPoint: next });
		},
		[activeSessionKey, clearSessionLayers, dispatch]
	);

	const startInvestigationFlow = useCallback(
		({ startingPoint: next }: StartInvestigationFlowOptions) => {
			dispatch({ type: "startInvestigationFlow", startingPoint: next });
		},
		[dispatch]
	);

	return useMemo(
		() => ({
			navigate,
			isEvidenceRemoved,
			beginDataRetrieval,
			clearEvidenceEntryMode,
			beginRcaAnalysis,
			clearRcaEntryMode,
			resetFlow,
			updateStartingPoint,
			startInvestigationFlow,
		}),
		[
			navigate,
			isEvidenceRemoved,
			beginDataRetrieval,
			clearEvidenceEntryMode,
			beginRcaAnalysis,
			clearRcaEntryMode,
			resetFlow,
			updateStartingPoint,
			startInvestigationFlow,
		]
	);
}
