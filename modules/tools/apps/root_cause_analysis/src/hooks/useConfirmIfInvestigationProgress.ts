import { useCallback, useEffect, useRef, useState } from "react";

import { useNavigation } from "@/hooks/useNavigation";
import { hasInvestigationProgress } from "@/services/investigationNavigation";

export interface ConfirmIfInvestigationProgressResult {
	confirmOpen: boolean;
	setConfirmOpen: (open: boolean) => void;
	trigger: () => void;
	confirm: () => void;
}

/**
 * Guards an action with a confirmation dialog when the active investigation
 * already has saved evidence or RCA progress.
 */
export function useConfirmIfInvestigationProgress(
	onAction: () => void
): ConfirmIfInvestigationProgressResult {
	const {
		activeFlow,
		activeSessionKey,
		investigationEvidenceCache,
		rcaCache,
		fetchStoredSession,
	} = useNavigation();
	const [confirmOpen, setConfirmOpen] = useState(false);

	const hasMemoryProgress = hasInvestigationProgress(
		activeSessionKey,
		investigationEvidenceCache,
		rcaCache
	);

	const shouldCheckStore =
		activeFlow === "investigation" &&
		Boolean(activeSessionKey) &&
		!hasMemoryProgress;

	const [storedCheck, setStoredCheck] = useState<{
		sessionKey: string | null;
		hasStoredProgress: boolean;
	} | null>(null);

	const mountedRef = useRef(true);
	useEffect(() => {
		mountedRef.current = true;
		return () => {
			mountedRef.current = false;
		};
	}, []);

	useEffect(() => {
		if (!shouldCheckStore || !activeSessionKey) return;
		let cancelled = false;
		void fetchStoredSession()
			.then((session) => {
				if (cancelled || !mountedRef.current) return;
				setStoredCheck({
					sessionKey: activeSessionKey,
					hasStoredProgress: Boolean(session?.evidence || session?.rca),
				});
			})
			.catch(() => {
				if (cancelled || !mountedRef.current) return;
				setStoredCheck({
					sessionKey: activeSessionKey,
					hasStoredProgress: false,
				});
			});
		return () => {
			cancelled = true;
		};
	}, [shouldCheckStore, activeSessionKey, fetchStoredSession]);

	const resolvedForCurrentSession =
		storedCheck !== null && storedCheck.sessionKey === activeSessionKey;
	const hasStoredProgress = resolvedForCurrentSession
		? storedCheck.hasStoredProgress
		: false;

	const needsConfirmation = hasInvestigationProgress(
		activeSessionKey,
		investigationEvidenceCache,
		rcaCache,
		hasStoredProgress
	);

	const trigger = useCallback(() => {
		if (needsConfirmation) {
			setConfirmOpen(true);
			return;
		}
		if (shouldCheckStore && !resolvedForCurrentSession) {
			void fetchStoredSession()
				.then((session) => {
					if (!mountedRef.current) return;
					const hasStored = Boolean(session?.evidence || session?.rca);
					setStoredCheck({
						sessionKey: activeSessionKey,
						hasStoredProgress: hasStored,
					});
					if (hasStored) {
						setConfirmOpen(true);
					} else {
						onAction();
					}
				})
				.catch(() => {
					if (!mountedRef.current) return;
					setConfirmOpen(true);
				});
			return;
		}
		onAction();
	}, [
		needsConfirmation,
		shouldCheckStore,
		resolvedForCurrentSession,
		fetchStoredSession,
		activeSessionKey,
		onAction,
	]);

	const confirm = useCallback(() => {
		setConfirmOpen(false);
		onAction();
	}, [onAction]);

	return {
		confirmOpen,
		setConfirmOpen,
		trigger,
		confirm,
	};
}
