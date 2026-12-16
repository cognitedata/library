import { createContext, useCallback, useContext, useState } from "react";

import { useNavigation } from "@/hooks/useNavigation";
import { useStoredSessionLookup } from "@/hooks/useStoredSessionLookup";
import {
	getMaxReachableWorkflowBarIndex,
	getWorkflowBarStepIndex,
	hasInvestigationRcaDraft,
} from "@/services/investigationNavigation";
import type { Page } from "@/types/navigation";

const defaultDependencies = {
	useNavigation,
};

export type AgentWorkflowBarViewModelContextType = typeof defaultDependencies;

export const AgentWorkflowBarViewModelContext =
	createContext<AgentWorkflowBarViewModelContextType>(defaultDependencies);

export interface AgentWorkflowBarViewModel {
	isVisible: boolean;
	currentStepIndex: number;
	maxReachableIndex: number;
	progressValue: number;
	progressPercent: number;
	storedLayersResolved: boolean;
	isResetDialogOpen: boolean;
	setIsResetDialogOpen: (open: boolean) => void;
	openResetDialog: () => void;
	confirmReset: () => void;
	isStepNavigable: (index: number) => boolean;
	handleStepClick: (page: Page, targetIndex: number) => Promise<void>;
}

export function useAgentWorkflowBarViewModel(
	stepCount: number
): AgentWorkflowBarViewModel {
	const { useNavigation: useNav } = useContext(
		AgentWorkflowBarViewModelContext
	);
	const {
		currentPage,
		navigate,
		activeFlow,
		resetFlow,
		activeSessionKey,
		investigationEvidenceCache,
		rcaCache,
		fetchStoredSession,
		loadEvidenceFromStore,
		loadRcaFromStore,
		clearEvidenceAndRcaLayers,
	} = useNav();

	const sessionKey = activeSessionKey;
	const memoryEvidence = sessionKey
		? investigationEvidenceCache[sessionKey]
		: undefined;
	const memoryRca = sessionKey ? rcaCache[sessionKey] : undefined;
	const memoryRcaText = memoryRca?.trim() ?? "";

	const [isResetDialogOpen, setIsResetDialogOpen] = useState(false);

	const {
		data: storedLayers,
		isTracking: shouldTrackStoredSession,
		isResolved: storedLookupResolved,
	} = useStoredSessionLookup({
		activeFlow,
		sessionKey,
		fetchStoredSession,
		select: (session) => ({
			hasStoredEvidence: session?.evidence != null,
			hasStoredRca: Boolean(session?.rca?.text?.trim()),
		}),
		refreshDeps: [investigationEvidenceCache, rcaCache],
	});

	const storedLayersResolved =
		!shouldTrackStoredSession ||
		storedLookupResolved ||
		memoryEvidence != null ||
		memoryRcaText.length > 0;

	const hasStoredEvidence = Boolean(storedLayers?.hasStoredEvidence);
	const hasStoredRca = Boolean(storedLayers?.hasStoredRca);

	const hasEvidence = memoryEvidence != null || hasStoredEvidence;
	const hasRca = hasInvestigationRcaDraft(sessionKey, rcaCache, hasStoredRca);

	const currentStepIndex = getWorkflowBarStepIndex(currentPage);
	const maxReachableIndex = getMaxReachableWorkflowBarIndex(
		currentStepIndex,
		hasEvidence,
		hasRca
	);
	const progressValue = Math.max(1, currentStepIndex + 1);
	const progressPercent = (progressValue / stepCount) * 100;

	const isStepNavigable = useCallback(
		(index: number) =>
			index <= maxReachableIndex &&
			(storedLayersResolved ||
				(currentStepIndex >= 0 && index <= currentStepIndex)),
		[currentStepIndex, maxReachableIndex, storedLayersResolved]
	);

	const handleStepClick = useCallback(
		async (page: Page, targetIndex: number) => {
			if (targetIndex > maxReachableIndex) return;

			const isForwardJump =
				currentStepIndex >= 0
					? targetIndex > currentStepIndex
					: targetIndex > 0;

			if (isForwardJump) {
				if (targetIndex >= 1 && hasStoredEvidence && memoryEvidence == null) {
					await loadEvidenceFromStore();
				}
				if (targetIndex >= 2 && hasStoredRca && memoryRca == null) {
					await loadRcaFromStore();
				}
			}

			navigate(page);
		},
		[
			currentStepIndex,
			hasStoredEvidence,
			hasStoredRca,
			loadEvidenceFromStore,
			loadRcaFromStore,
			maxReachableIndex,
			memoryEvidence,
			memoryRca,
			navigate,
		]
	);

	const openResetDialog = useCallback(() => {
		setIsResetDialogOpen(true);
	}, []);

	const confirmReset = useCallback(() => {
		setIsResetDialogOpen(false);
		void clearEvidenceAndRcaLayers();
		resetFlow();
	}, [clearEvidenceAndRcaLayers, resetFlow]);

	return {
		isVisible: activeFlow === "investigation",
		currentStepIndex,
		maxReachableIndex,
		progressValue,
		progressPercent,
		storedLayersResolved,
		isResetDialogOpen,
		setIsResetDialogOpen,
		openResetDialog,
		confirmReset,
		isStepNavigable,
		handleStepClick,
	};
}
