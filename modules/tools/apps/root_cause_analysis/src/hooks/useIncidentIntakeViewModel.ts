import { useCogniteSdk } from "@cognite/app-sdk/react";
import {
	createContext,
	useCallback,
	useContext,
	useRef,
	useState,
} from "react";

import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import { useNavigation } from "@/hooks/useNavigation";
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

	const [selectedNotification, setSelectedNotification] =
		useState<StartingPointNotification | null>(null);
	const [resolvedAsset, setResolvedAsset] = useState<AssetSummary | null>(null);
	const [isResolvingAsset, setIsResolvingAsset] = useState(false);
	const [resolveError, setResolveError] = useState<string | null>(null);
	const [problemDescription, setProblemDescription] = useState("");
	const resolveRequestIdRef = useRef(0);

	const hasEntrySelection = Boolean(
		selectedNotification || resolvedAsset || isResolvingAsset
	);
	const showUnifiedSearch = !hasEntrySelection;
	const needsManualAsset =
		!resolvedAsset && !isResolvingAsset && selectedNotification !== null;

	const canStart =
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

	const startInvestigation = useCallback(() => {
		if (!resolvedAsset || !canStart) return;

		const startingPoint: StartingPointData = {
			asset: resolvedAsset,
			problemDescription: problemDescription.trim(),
			...(selectedNotification ? { notification: selectedNotification } : {}),
		};

		startInvestigationFlow({ startingPoint });
	}, [
		canStart,
		problemDescription,
		resolvedAsset,
		selectedNotification,
		startInvestigationFlow,
	]);

	return {
		selectedNotification,
		resolvedAsset,
		problemDescription,
		isResolvingAsset,
		resolveError,
		showUnifiedSearch,
		needsManualAsset,
		canStart,
		setProblemDescription,
		handleSelectResult,
		handleManualAssetSelect,
		clearSelection,
		clearAssetOnly,
		startInvestigation,
	};
}
