import { Label } from "@cognite/aura/components/label";
import { Textarea } from "@cognite/aura/components/textarea";
import type { RefObject } from "react";

import {
	AssetResolvingBadge,
	SelectionDetailBadge,
} from "@/components/incident/SelectionDetailBadge";
import { UnifiedIntakeSearch } from "@/components/incident/UnifiedIntakeSearch";
import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import {
	buildIntakeSelectionFromAsset,
	buildIntakeSelectionFromNotification,
	FULL_WIDTH_INTAKE_CHIP_CONTEXT,
} from "@/services/intakeSelection";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointNotification } from "@/types/startingPoint";

export interface IntakeSelectionFormViewModel {
	selectedNotification: StartingPointNotification | null;
	resolvedAsset: AssetSummary | null;
	problemDescription: string;
	isResolvingAsset: boolean;
	resolveError: string | null;
	showUnifiedSearch: boolean;
	needsManualAsset: boolean;
	setProblemDescription: (value: string) => void;
	handleSelectResult: (result: IntakeEntrySearchResult) => void;
	handleManualAssetSelect: (asset: AssetSummary) => void;
	clearSelection: () => void;
	clearAssetOnly: () => void;
}

export interface IntakeSelectionFormProps {
	vm: IntakeSelectionFormViewModel;
	enabled: boolean;
	idPrefix: string;
	problemDescriptionRef?: RefObject<HTMLTextAreaElement | null>;
}

export function IntakeSelectionForm({
	vm,
	enabled,
	idPrefix,
	problemDescriptionRef,
}: IntakeSelectionFormProps) {
	const {
		selectedNotification,
		resolvedAsset,
		problemDescription,
		isResolvingAsset,
		resolveError,
		showUnifiedSearch,
		needsManualAsset,
		setProblemDescription,
		handleSelectResult,
		handleManualAssetSelect,
		clearSelection,
		clearAssetOnly,
	} = vm;

	const manualAssetSearchId = `${idPrefix}-manual-asset-search`;
	const problemDescriptionId = `${idPrefix}-problem-description`;

	return (
		<>
			{showUnifiedSearch ? (
				<UnifiedIntakeSearch
					enabled={enabled}
					onSelectResult={handleSelectResult}
				/>
			) : (
				<div className="flex w-full flex-col gap-3">
					{selectedNotification && (
						<SelectionDetailBadge
							{...buildIntakeSelectionFromNotification(
								selectedNotification,
								FULL_WIDTH_INTAKE_CHIP_CONTEXT
							)}
							fullWidth
							onClear={clearSelection}
						/>
					)}
					{resolvedAsset && (
						<SelectionDetailBadge
							{...buildIntakeSelectionFromAsset(
								resolvedAsset,
								FULL_WIDTH_INTAKE_CHIP_CONTEXT
							)}
							fullWidth
							onClear={selectedNotification ? clearAssetOnly : clearSelection}
						/>
					)}
					{isResolvingAsset && !resolvedAsset && <AssetResolvingBadge />}
					{needsManualAsset && (
						<div className="flex flex-col gap-2">
							<p className="text-sm text-muted-foreground">
								No asset linked to this notification. Search for an asset to
								continue.
							</p>
							<UnifiedIntakeSearch
								enabled={enabled}
								assetOnly
								inputId={manualAssetSearchId}
								label="Search assets"
								placeholder="Search assets by ID or name…"
								onSelectResult={(result) => {
									if (result.kind === "asset") {
										handleManualAssetSelect(result.asset);
									}
								}}
							/>
						</div>
					)}
					{resolveError && (
						<p className="text-sm text-destructive" role="alert">
							{resolveError}
						</p>
					)}
				</div>
			)}

			<div className="flex flex-col gap-2">
				<Label htmlFor={problemDescriptionId}>Problem description</Label>
				<Textarea
					ref={problemDescriptionRef}
					id={problemDescriptionId}
					rows={6}
					className="min-h-[8.5rem] w-full max-w-full"
					value={problemDescription}
					onChange={(event) => setProblemDescription(event.target.value)}
					placeholder="Describe the failure or anomaly"
				/>
			</div>
		</>
	);
}
