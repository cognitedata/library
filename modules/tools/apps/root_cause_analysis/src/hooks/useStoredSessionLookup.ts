import { useEffect, useRef, useState } from "react";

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

	const [lookup, setLookup] = useState<{
		sessionKey: string;
		data: T;
		resolved: boolean;
	} | null>(null);

	useEffect(() => {
		if (!isTracking || !sessionKey) {
			return;
		}

		let cancelled = false;

		void fetchStoredSession().then((session) => {
			if (cancelled) return;
			setLookup({
				sessionKey,
				data: selectRef.current(session),
				resolved: true,
			});
		});

		return () => {
			cancelled = true;
		};
	}, [isTracking, sessionKey, fetchStoredSession, ...refreshDeps]);

	const isResolved =
		isTracking && lookup?.sessionKey === sessionKey && lookup.resolved;

	const data = isResolved ? lookup.data : null;

	const isChecking =
		isTracking && !hasMemoryCache && lookup?.sessionKey !== sessionKey;

	return {
		data,
		isTracking,
		isResolved,
		isChecking,
	};
}
