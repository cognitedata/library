import type { CogniteClient } from "@cognite/sdk";
import { useCallback, useRef, useState } from "react";

import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import {
	buildProblemDescriptionFromNotification,
	notificationHasLinkedAsset,
} from "@/services/intakeProblemDescription";
import { resolveAssetFromRef as defaultResolveAssetFromRef } from "@/services/resolveIntakeAsset";
import type { AssetSummary } from "@/types/asset";
import type {
	StartingPointData,
	StartingPointNotification,
} from "@/types/startingPoint";

export interface UseStartingPointSelectionOptions {
	initial?: StartingPointData;
	sdk?: CogniteClient | null;
	resolveAssetFromRef?: typeof defaultResolveAssetFromRef;
}

export interface StartingPointSelectionState {
	selectedNotification: StartingPointNotification | null;
	resolvedAsset: AssetSummary | null;
	problemDescription: string;
	isResolvingAsset: boolean;
	resolveError: string | null;
	showUnifiedSearch: boolean;
	needsManualAsset: boolean;
	canSubmit: boolean;
	setProblemDescription: (value: string) => void;
	handleSelectResult: (result: IntakeEntrySearchResult) => void;
	handleManualAssetSelect: (asset: AssetSummary) => void;
	clearSelection: () => void;
	clearAssetOnly: () => void;
	buildStartingPoint: () => StartingPointData | null;
}

export function useStartingPointSelection({
	initial,
	sdk,
	resolveAssetFromRef = defaultResolveAssetFromRef,
}: UseStartingPointSelectionOptions = {}): StartingPointSelectionState {
	const [selectedNotification, setSelectedNotification] =
		useState<StartingPointNotification | null>(initial?.notification ?? null);
	const [resolvedAsset, setResolvedAsset] = useState<AssetSummary | null>(
		() => initial?.asset ?? null
	);
	const [isResolvingAsset, setIsResolvingAsset] = useState(false);
	const [resolveError, setResolveError] = useState<string | null>(null);
	const [problemDescription, setProblemDescription] = useState(
		initial?.problemDescription ?? ""
	);
	const resolveRequestIdRef = useRef(0);

	const nextResolveRequestId = useCallback(() => {
		resolveRequestIdRef.current += 1;
		return resolveRequestIdRef.current;
	}, []);

	const cancelPendingResolve = useCallback(() => {
		nextResolveRequestId();
		setIsResolvingAsset(false);
	}, [nextResolveRequestId]);

	const hasEntrySelection = Boolean(
		selectedNotification || resolvedAsset || isResolvingAsset
	);
	const showUnifiedSearch = !hasEntrySelection;
	const needsManualAsset =
		!resolvedAsset && !isResolvingAsset && selectedNotification !== null;

	const canSubmit =
		resolvedAsset !== null &&
		problemDescription.trim().length > 0 &&
		!isResolvingAsset;

	const clearSelection = useCallback(() => {
		cancelPendingResolve();
		setSelectedNotification(null);
		setResolvedAsset(null);
		setResolveError(null);
		setProblemDescription("");
	}, [cancelPendingResolve]);

	const clearAssetOnly = useCallback(() => {
		cancelPendingResolve();
		setResolvedAsset(null);
	}, [cancelPendingResolve]);

	const resolveLinkedAsset = useCallback(
		async (notification: StartingPointNotification) => {
			if (!notificationHasLinkedAsset(notification) || !notification.assetRef) {
				return;
			}
			if (!sdk) {
				setResolveError("Connecting to CDF…");
				return;
			}

			const requestId = nextResolveRequestId();
			setIsResolvingAsset(true);
			try {
				const asset = await resolveAssetFromRef(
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
		[sdk, resolveAssetFromRef, nextResolveRequestId]
	);

	const handleSelectNotification = useCallback(
		(notification: StartingPointNotification) => {
			cancelPendingResolve();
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
		[cancelPendingResolve, resolveLinkedAsset]
	);

	const handleSelectAsset = useCallback(
		(asset: AssetSummary) => {
			cancelPendingResolve();
			setSelectedNotification(null);
			setResolvedAsset(asset);
			setResolveError(null);
		},
		[cancelPendingResolve]
	);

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

	const handleManualAssetSelect = useCallback(
		(asset: AssetSummary) => {
			cancelPendingResolve();
			setResolvedAsset(asset);
			setResolveError(null);
		},
		[cancelPendingResolve]
	);

	const buildStartingPoint = useCallback((): StartingPointData | null => {
		if (!resolvedAsset || !canSubmit) return null;

		return {
			asset: resolvedAsset,
			problemDescription: problemDescription.trim(),
			...(selectedNotification ? { notification: selectedNotification } : {}),
		};
	}, [canSubmit, problemDescription, resolvedAsset, selectedNotification]);

	return {
		selectedNotification,
		resolvedAsset,
		problemDescription,
		isResolvingAsset,
		resolveError,
		showUnifiedSearch,
		needsManualAsset,
		canSubmit,
		setProblemDescription,
		handleSelectResult,
		handleManualAssetSelect,
		clearSelection,
		clearAssetOnly,
		buildStartingPoint,
	};
}
