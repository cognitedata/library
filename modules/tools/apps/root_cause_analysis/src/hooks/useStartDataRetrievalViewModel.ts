import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useState,
} from "react";

import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { formatInvestigationCacheAge } from "@/utils/investigationCacheTime";

const defaultDependencies = {
	useNavigation,
	useInvestigationSessionKey,
};

export type StartDataRetrievalViewModelContextType = typeof defaultDependencies;

export const StartDataRetrievalViewModelContext =
	createContext<StartDataRetrievalViewModelContextType>(defaultDependencies);

export interface StartDataRetrievalViewModel {
	isCheckingStore: boolean;
	showCachedMenu: boolean;
	cacheAgeIso: string | null;
	cacheAgeLabel: string | null;
	handleRunFresh: () => void;
	handleUseCached: () => void;
}

export function useStartDataRetrievalViewModel(): StartDataRetrievalViewModel {
	const { useNavigation: useNav, useInvestigationSessionKey: useSessionKey } =
		useContext(StartDataRetrievalViewModelContext);
	const {
		activeFlow,
		beginDataRetrieval,
		fetchStoredSession,
		investigationEvidenceCache,
	} = useNav();
	const sessionKey = useSessionKey();
	const memoryCached = sessionKey
		? investigationEvidenceCache[sessionKey]
		: undefined;

	const shouldTrackStoredSession =
		activeFlow === "investigation" && sessionKey != null;

	const [sessionLookup, setSessionLookup] = useState<{
		sessionKey: string;
		completedAt: string | null;
		resolved: boolean;
	} | null>(null);

	useEffect(() => {
		if (!shouldTrackStoredSession || !sessionKey) {
			return;
		}

		let cancelled = false;

		void fetchStoredSession().then((session) => {
			if (cancelled) return;
			setSessionLookup({
				sessionKey,
				completedAt: session?.evidence?.completedAt ?? null,
				resolved: true,
			});
		});

		return () => {
			cancelled = true;
		};
	}, [shouldTrackStoredSession, sessionKey, fetchStoredSession]);

	const storedEvidenceCompletedAt =
		shouldTrackStoredSession &&
		sessionLookup?.sessionKey === sessionKey &&
		sessionLookup.resolved
			? sessionLookup.completedAt
			: null;

	const isCheckingStore =
		shouldTrackStoredSession &&
		!memoryCached &&
		sessionLookup?.sessionKey !== sessionKey;

	const handleRunFresh = useCallback(() => {
		beginDataRetrieval("run-fresh");
	}, [beginDataRetrieval]);

	const handleUseCached = useCallback(() => {
		beginDataRetrieval("use-cached");
	}, [beginDataRetrieval]);

	const hasCachedEvidence =
		memoryCached != null || storedEvidenceCompletedAt != null;

	const showCachedMenu =
		activeFlow === "investigation" && !isCheckingStore && hasCachedEvidence;

	const cacheAgeIso =
		storedEvidenceCompletedAt ??
		(memoryCached ? new Date().toISOString() : null);

	const cacheAgeLabel = cacheAgeIso
		? formatInvestigationCacheAge(cacheAgeIso)
		: null;

	return {
		isCheckingStore,
		showCachedMenu,
		cacheAgeIso,
		cacheAgeLabel,
		handleRunFresh,
		handleUseCached,
	};
}
