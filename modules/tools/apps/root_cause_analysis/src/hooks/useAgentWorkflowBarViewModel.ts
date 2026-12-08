import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useState,
} from "react";

import { useNavigation } from "@/hooks/useNavigation";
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

	const shouldTrackStoredSession =
		activeFlow === "investigation" && sessionKey != null;

	const [sessionLookup, setSessionLookup] = useState<{
		sessionKey: string;
		hasStoredEvidence: boolean;
		hasStoredRca: boolean;
		resolved: boolean;
	} | null>(null);
	const [isResetDialogOpen, setIsResetDialogOpen] = useState(false);

	useEffect(() => {
		if (!shouldTrackStoredSession || !sessionKey) {
			return;
		}
		void investigationEvidenceCache;
		void rcaCache;

		let cancelled = false;

		void fetchStoredSession().then((session) => {
			if (cancelled) return;
			setSessionLookup({
				sessionKey,
				hasStoredEvidence: session?.evidence != null,
				hasStoredRca: Boolean(session?.rca?.text?.trim()),
				resolved: true,
			});
		});

		return () => {
			cancelled = true;
		};
	}, [
		shouldTrackStoredSession,
		sessionKey,
		fetchStoredSession,
		investigationEvidenceCache,
		rcaCache,
	]);

	const storedSessionLookup =
		sessionLookup?.sessionKey === sessionKey ? sessionLookup : null;

	const storedLayersResolved =
		!shouldTrackStoredSession ||
		storedSessionLookup?.resolved === true ||
		memoryEvidence != null ||
		memoryRcaText.length > 0;

	const hasStoredEvidence =
		shouldTrackStoredSession &&
		storedSessionLookup?.resolved === true &&
		storedSessionLookup.hasStoredEvidence;

	const hasStoredRca =
		shouldTrackStoredSession &&
		storedSessionLookup?.resolved === true &&
		storedSessionLookup.hasStoredRca;

	const hasEvidence = memoryEvidence != null || Boolean(hasStoredEvidence);
	const hasRca = hasInvestigationRcaDraft(
		sessionKey,
		rcaCache,
		Boolean(hasStoredRca)
	);

	const currentStepIndex = getWorkflowBarStepIndex(currentPage);
	const maxReachableIndex = getMaxReachableWorkflowBarIndex(
		currentStepIndex,
		hasEvidence,
		hasRca
	);
	const progressValue = maxReachableIndex + 1;
	const progressPercent = ((maxReachableIndex + 1) / stepCount) * 100;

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
