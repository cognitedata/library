import { useCogniteSdk } from "@cognite/app-sdk/react";
import { createContext, useCallback, useContext } from "react";

import {
	type StartingPointSelectionState,
	useStartingPointSelection,
} from "@/hooks/useStartingPointSelection";
import { resolveAssetFromRef } from "@/services/resolveIntakeAsset";
import type { StartingPointData } from "@/types/startingPoint";

const defaultDependencies = {
	useCogniteSdk,
	resolveAssetFromRef,
};

export type ChangeStartingPointViewModelContextType =
	typeof defaultDependencies;

export const ChangeStartingPointViewModelContext =
	createContext<ChangeStartingPointViewModelContextType>(defaultDependencies);

export type ChangeStartingPointViewModel = Omit<
	StartingPointSelectionState,
	"canSubmit" | "buildStartingPoint"
> & {
	canSave: boolean;
	saveChanges: () => void;
};

export interface UseChangeStartingPointViewModelOptions {
	initialStartingPoint: StartingPointData;
	onSave: (startingPoint: StartingPointData) => void;
}

export function useChangeStartingPointViewModel({
	initialStartingPoint,
	onSave,
}: UseChangeStartingPointViewModelOptions): ChangeStartingPointViewModel {
	const { useCogniteSdk: useSdk, resolveAssetFromRef: resolveAsset } =
		useContext(ChangeStartingPointViewModelContext);
	const sdk = useSdk();

	const {
		canSubmit: canSave,
		buildStartingPoint,
		...selection
	} = useStartingPointSelection({
		initial: initialStartingPoint,
		sdk,
		resolveAssetFromRef: resolveAsset,
	});

	const saveChanges = useCallback(() => {
		const startingPoint = buildStartingPoint();
		if (!startingPoint) return;

		onSave(startingPoint);
	}, [buildStartingPoint, onSave]);

	return {
		...selection,
		canSave,
		saveChanges,
	};
}
