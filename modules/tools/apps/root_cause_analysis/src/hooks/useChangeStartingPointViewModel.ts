import { useCogniteSdk } from "@cognite/app-sdk/react";
import {
	createContext,
	useCallback,
	useContext,
	useRef,
	useState,
} from "react";

import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import {
	buildProblemDescriptionFromNotification,
	notificationHasLinkedAsset,
} from "@/services/intakeProblemDescription";
import { resolveAssetFromRef } from "@/services/resolveIntakeAsset";
import type { AssetSummary } from "@/types/asset";
import type {
	StartingPointData,
	StartingPointNotification,
} from "@/types/startingPoint";

const defaultDependencies = {
	useCogniteSdk,
	resolveAssetFromRef,
};

export type ChangeStartingPointViewModelContextType =
	typeof defaultDependencies;

export const ChangeStartingPointViewModelContext =
	createContext<ChangeStartingPointViewModelContextType>(defaultDependencies);

export interface ChangeStartingPointViewModel {
	selectedNotification: StartingPointNotification | null;
	resolvedAsset: AssetSummary | null;
	problemDescription: string;
	isResolvingAsset: boolean;
	resolveError: string | null;
	showUnifiedSearch: boolean;
	needsManualAsset: boolean;
	canSave: boolean;
	setProblemDescription: (value: string) => void;
	handleSelectResult: (result: IntakeEntrySearchResult) => void;
	handleManualAssetSelect: (asset: AssetSummary) => void;
	clearSelection: () => void;
	clearAssetOnly: () => void;
	saveChanges: () => void;
}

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

	const [selectedNotification, setSelectedNotification] =
		useState<StartingPointNotification | null>(
			initialStartingPoint.notification ?? null
		);
	const [resolvedAsset, setResolvedAsset] = useState<AssetSummary | null>(
		() => initialStartingPoint.asset
	);
	const [isResolvingAsset, setIsResolvingAsset] = useState(false);
	const [resolveError, setResolveError] = useState<string | null>(null);
	const [problemDescription, setProblemDescription] = useState(
		initialStartingPoint.problemDescription
	);
	const resolveRequestIdRef = useRef(0);

	const hasEntrySelection = Boolean(
		selectedNotification || resolvedAsset || isResolvingAsset
	);
	const showUnifiedSearch = !hasEntrySelection;
	const needsManualAsset =
		!resolvedAsset && !isResolvingAsset && selectedNotification !== null;

	const canSave =
		resolvedAsset !== null &&
		problemDescription.trim().length > 0 &&
		!isResolvingAsset;

	const clearSelection = useCallback(() => {
		resolveRequestIdRef.current += 1;
		setIsResolvingAsset(false);
		setSelectedNotification(null);
		setResolvedAsset(null);
		setResolveError(null);
		setProblemDescription("");
	}, []);

	const clearAssetOnly = useCallback(() => {
		resolveRequestIdRef.current += 1;
		setIsResolvingAsset(false);
		setResolvedAsset(null);
	}, []);

	const resolveLinkedAsset = useCallback(
		async (notification: StartingPointNotification) => {
			if (!notificationHasLinkedAsset(notification) || !notification.assetRef) {
				return;
			}
			if (!sdk) {
				setResolveError("Connecting to CDF…");
				return;
			}

			const requestId = ++resolveRequestIdRef.current;
			setIsResolvingAsset(true);
			try {
				const asset = await resolveAsset(
					sdk,
					notification.assetRef.space,
					notification.assetRef.externalId
				);
				if (resolveRequestIdRef.current !== requestId) return;
				setResolvedAsset(asset);
			} catch (err) {
				if (resolveRequestIdRef.current !== requestId) return;
				setResolveError(
					err instanceof Error ? err.message : "Failed to load linked asset"
				);
			} finally {
				if (resolveRequestIdRef.current === requestId) {
					setIsResolvingAsset(false);
				}
			}
		},
		[sdk, resolveAsset]
	);

	const handleSelectNotification = useCallback(
		(notification: StartingPointNotification) => {
			resolveRequestIdRef.current += 1;
			setIsResolvingAsset(false);
			setSelectedNotification(notification);
			setResolvedAsset(null);
			setResolveError(null);
			setProblemDescription(
				buildProblemDescriptionFromNotification(notification)
			);

			if (notificationHasLinkedAsset(notification)) {
				void resolveLinkedAsset(notification);
			}
		},
		[resolveLinkedAsset]
	);

	const handleSelectAsset = useCallback((asset: AssetSummary) => {
		resolveRequestIdRef.current += 1;
		setIsResolvingAsset(false);
		setSelectedNotification(null);
		setResolvedAsset(asset);
		setResolveError(null);
	}, []);

	const handleSelectResult = useCallback(
		(result: IntakeEntrySearchResult) => {
			if (result.kind === "notification") {
				handleSelectNotification(result.notification);
				return;
			}
			handleSelectAsset(result.asset);
		},
		[handleSelectAsset, handleSelectNotification]
	);

	const handleManualAssetSelect = useCallback((asset: AssetSummary) => {
		resolveRequestIdRef.current += 1;
		setIsResolvingAsset(false);
		setResolvedAsset(asset);
		setResolveError(null);
	}, []);

	const saveChanges = useCallback(() => {
		if (!resolvedAsset || !canSave) return;

		const startingPoint: StartingPointData = {
			asset: resolvedAsset,
			problemDescription: problemDescription.trim(),
			...(selectedNotification ? { notification: selectedNotification } : {}),
		};

		onSave(startingPoint);
	}, [
		canSave,
		onSave,
		problemDescription,
		resolvedAsset,
		selectedNotification,
	]);

	return {
		selectedNotification,
		resolvedAsset,
		problemDescription,
		isResolvingAsset,
		resolveError,
		showUnifiedSearch,
		needsManualAsset,
		canSave,
		setProblemDescription,
		handleSelectResult,
		handleManualAssetSelect,
		clearSelection,
		clearAssetOnly,
		saveChanges,
	};
}
