import { useCogniteSdk } from "@cognite/app-sdk/react";
import { createContext, useCallback, useContext } from "react";

import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import { useNavigation } from "@/hooks/useNavigation";
import { useStartingPointSelection } from "@/hooks/useStartingPointSelection";
import { resolveAssetFromRef } from "@/services/resolveIntakeAsset";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointNotification } from "@/types/startingPoint";

const defaultDependencies = {
	useNavigation,
	useCogniteSdk,
	resolveAssetFromRef,
};

export type IncidentIntakeViewModelContextType = typeof defaultDependencies;
export const IncidentIntakeViewModelContext =
	createContext<IncidentIntakeViewModelContextType>(defaultDependencies);

export interface IncidentIntakeViewModel {
	selectedNotification: StartingPointNotification | null;
	resolvedAsset: AssetSummary | null;
	problemDescription: string;
	isResolvingAsset: boolean;
	resolveError: string | null;
	showUnifiedSearch: boolean;
	needsManualAsset: boolean;
	canStart: boolean;
	setProblemDescription: (value: string) => void;
	handleSelectResult: (result: IntakeEntrySearchResult) => void;
	handleManualAssetSelect: (asset: AssetSummary) => void;
	clearSelection: () => void;
	clearAssetOnly: () => void;
	startInvestigation: () => void;
}

export function useIncidentIntakeViewModel(): IncidentIntakeViewModel {
	const {
		useNavigation: useNav,
		useCogniteSdk: useSdk,
		resolveAssetFromRef: resolveAsset,
	} = useContext(IncidentIntakeViewModelContext);
	const { startInvestigationFlow } = useNav();
	const sdk = useSdk();

	const {
		canSubmit: canStart,
		buildStartingPoint,
		...selection
	} = useStartingPointSelection({
		sdk,
		resolveAssetFromRef: resolveAsset,
	});

	const startInvestigation = useCallback(() => {
		const startingPoint = buildStartingPoint();
		if (!startingPoint) return;

		startInvestigationFlow({ startingPoint });
	}, [buildStartingPoint, startInvestigationFlow]);

	return {
		...selection,
		canStart,
		startInvestigation,
	};
}
