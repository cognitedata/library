import { Button } from "@cognite/aura/components/button";
import { Label } from "@cognite/aura/components/label";
import { Textarea } from "@cognite/aura/components/textarea";
import { useEffect, useRef } from "react";

import {
	AssetResolvingBadge,
	SelectionDetailBadge,
} from "@/components/incident/SelectionDetailBadge";
import { UnifiedIntakeSearch } from "@/components/incident/UnifiedIntakeSearch";
import { PageShell } from "@/components/layout/Navigation";
import { useIncidentIntakeViewModel } from "@/hooks/useIncidentIntakeViewModel";
import {
	buildIntakeSelectionFromAsset,
	buildIntakeSelectionFromNotification,
	FULL_WIDTH_INTAKE_CHIP_CONTEXT,
} from "@/services/intakeSelection";

export function IncidentIntake() {
	const {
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
	} = useIncidentIntakeViewModel();

	const problemDescriptionRef = useRef<HTMLTextAreaElement>(null);
	const prevShowUnifiedSearchRef = useRef(showUnifiedSearch);

	useEffect(() => {
		const wasShowingSearch = prevShowUnifiedSearchRef.current;
		prevShowUnifiedSearchRef.current = showUnifiedSearch;
		if (wasShowingSearch && !showUnifiedSearch && !needsManualAsset) {
			problemDescriptionRef.current?.focus();
		}
	}, [showUnifiedSearch, needsManualAsset]);

	return (
		<PageShell
			title="Start investigation"
			description="Search for an asset or notification, describe the problem, and start the investigation."
		>
			<div className="flex flex-col gap-6">
				{showUnifiedSearch ? (
					<UnifiedIntakeSearch enabled onSelectResult={handleSelectResult} />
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
									enabled
									assetOnly
									inputId="intake-manual-asset-search"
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
					<Label htmlFor="problem-description">Problem description</Label>
					<Textarea
						ref={problemDescriptionRef}
						id="problem-description"
						rows={6}
						className="min-h-[8.5rem] w-full max-w-full"
						value={problemDescription}
						onChange={(event) => setProblemDescription(event.target.value)}
						placeholder="Describe the failure or anomaly"
					/>
				</div>

				<Button disabled={!canStart} onClick={startInvestigation}>
					Start investigation
				</Button>
			</div>
		</PageShell>
	);
}
