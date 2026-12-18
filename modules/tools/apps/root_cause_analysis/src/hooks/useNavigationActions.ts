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
	const dispatchActions = useMemo(
		() => ({
			navigate: (page: Page) => dispatch({ type: "navigate", page }),
			beginDataRetrieval: (mode: EvidenceEntryMode) =>
				dispatch({ type: "beginDataRetrieval", mode }),
			clearEvidenceEntryMode: () =>
				dispatch({ type: "clearEvidenceEntryMode" }),
			beginRcaAnalysis: (mode: RcaEntryMode) =>
				dispatch({ type: "beginRcaAnalysis", mode }),
			clearRcaEntryMode: () => dispatch({ type: "clearRcaEntryMode" }),
			startInvestigationFlow: ({
				startingPoint: next,
			}: StartInvestigationFlowOptions) =>
				dispatch({ type: "startInvestigationFlow", startingPoint: next }),
		}),
		[dispatch]
	);

	const isEvidenceRemoved = useCallback(
		(sessionKey: string, kind: EvidenceKind, itemKey: string) => {
			return removedFromEvidence[sessionKey]?.[kind].includes(itemKey) ?? false;
		},
		[removedFromEvidence]
	);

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

	return useMemo(
		() => ({
			...dispatchActions,
			isEvidenceRemoved,
			resetFlow,
			updateStartingPoint,
		}),
		[dispatchActions, isEvidenceRemoved, resetFlow, updateStartingPoint]
	);
}
