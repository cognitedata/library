import { type Dispatch, useCallback, useEffect, useMemo, useRef } from "react";

import {
	type NavigationAction,
	PAGES_AUTO_HYDRATING_FROM_IDB,
	shouldAutoHydrateSnapshot,
} from "@/contexts/navigationReducer";
import { useNavigationSessionPersistence } from "@/hooks/useNavigationSessionPersistence";
import { resolveActiveSessionKey } from "@/services/investigationNavigation";
import type { PersistedNavigationSnapshot } from "@/services/navigationSessionStore";
import type { Page, WorkflowType } from "@/types/navigation";
import type { StartingPointData } from "@/types/startingPoint";

interface UseAutoHydrateFromRestoreParams {
	currentPage: Page;
	activeFlow: WorkflowType;
	startingPoint: StartingPointData | null;
	activeSessionKey: string | null;
	dispatch: Dispatch<NavigationAction>;
	loadEvidenceFromStore: () => Promise<boolean>;
	loadRcaFromStore: () => Promise<boolean>;
}

export function useAutoHydrateFromRestore({
	currentPage,
	activeFlow,
	startingPoint,
	activeSessionKey,
	dispatch,
	loadEvidenceFromStore,
	loadRcaFromStore,
}: UseAutoHydrateFromRestoreParams) {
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
		[dispatch]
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

	return { clearNavigationSession };
}
