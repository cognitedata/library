import { useCogniteSdk } from "@cognite/app-sdk/react";
import { createContext, useCallback, useContext } from "react";

import { useNavigation } from "@/hooks/useNavigation";
import {
	type StartingPointSelectionState,
	useStartingPointSelection,
} from "@/hooks/useStartingPointSelection";
import { resolveAssetFromRef } from "@/services/resolveIntakeAsset";

const defaultDependencies = {
	useNavigation,
	useCogniteSdk,
	resolveAssetFromRef,
};

export type IncidentIntakeViewModelContextType = typeof defaultDependencies;
export const IncidentIntakeViewModelContext =
	createContext<IncidentIntakeViewModelContextType>(defaultDependencies);

export type IncidentIntakeViewModel = Omit<
	StartingPointSelectionState,
	"canSubmit" | "buildStartingPoint"
> & {
	canStart: boolean;
	startInvestigation: () => void;
};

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
