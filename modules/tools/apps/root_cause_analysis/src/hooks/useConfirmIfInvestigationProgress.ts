import { useCallback, useState } from "react";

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
	const { activeSessionKey, investigationEvidenceCache, rcaCache } =
		useNavigation();
	const [confirmOpen, setConfirmOpen] = useState(false);

	const needsConfirmation = hasInvestigationProgress(
		activeSessionKey,
		investigationEvidenceCache,
		rcaCache
	);

	const trigger = useCallback(() => {
		if (needsConfirmation) {
			setConfirmOpen(true);
			return;
		}
		onAction();
	}, [needsConfirmation, onAction]);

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
