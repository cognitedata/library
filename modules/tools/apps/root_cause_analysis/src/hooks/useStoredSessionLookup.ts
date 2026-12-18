import { useQuery } from "@tanstack/react-query";
import { useRef } from "react";

import type { InvestigationSessionRecord } from "@/services/investigationSessionStore";
import type { WorkflowType } from "@/types/navigation";

export interface UseStoredSessionLookupOptions<T> {
	activeFlow: WorkflowType;
	sessionKey: string | null | undefined;
	fetchStoredSession: () => Promise<InvestigationSessionRecord | null>;
	select: (session: InvestigationSessionRecord | null) => T;
	hasMemoryCache?: boolean;
	refreshDeps?: readonly unknown[];
}

export interface StoredSessionLookupResult<T> {
	data: T | null;
	isTracking: boolean;
	isResolved: boolean;
	isChecking: boolean;
}

export function useStoredSessionLookup<T>({
	activeFlow,
	sessionKey,
	fetchStoredSession,
	select,
	hasMemoryCache = false,
	refreshDeps = [],
}: UseStoredSessionLookupOptions<T>): StoredSessionLookupResult<T> {
	const isTracking = activeFlow === "investigation" && sessionKey != null;

	const selectRef = useRef(select);
	selectRef.current = select;

	const prevDepsRef = useRef(refreshDeps);
	const revisionRef = useRef(0);
	if (
		prevDepsRef.current.length !== refreshDeps.length ||
		refreshDeps.some(
			(dep, index) => !Object.is(dep, prevDepsRef.current[index])
		)
	) {
		prevDepsRef.current = refreshDeps;
		revisionRef.current += 1;
	}

	const query = useQuery<T>({
		queryKey: ["storedSessionLookup", sessionKey, revisionRef.current],
		queryFn: async () => selectRef.current(await fetchStoredSession()),
		enabled: isTracking && Boolean(sessionKey),
		retry: false,
	});

	const isResolved = isTracking && query.isSuccess;
	const data = isResolved ? query.data : null;
	const isChecking = isTracking && !hasMemoryCache && query.isPending;

	return {
		data,
		isTracking,
		isResolved,
		isChecking,
	};
}
