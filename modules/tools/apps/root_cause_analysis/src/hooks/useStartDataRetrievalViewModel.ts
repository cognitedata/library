import { createContext, useCallback, useContext } from "react";

import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { useStoredSessionLookup } from "@/hooks/useStoredSessionLookup";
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

	const { data: storedEvidenceCompletedAt, isChecking: isCheckingStore } =
		useStoredSessionLookup({
			activeFlow,
			sessionKey,
			fetchStoredSession,
			select: (session) => session?.evidence?.completedAt ?? null,
			hasMemoryCache: memoryCached != null,
		});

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
