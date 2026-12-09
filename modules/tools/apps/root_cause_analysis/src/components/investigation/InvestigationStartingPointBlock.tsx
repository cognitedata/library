import { Button } from "@cognite/aura/components/button";
import { IconPencil } from "@tabler/icons-react";
import type { ReactNode } from "react";
import { useCallback, useState } from "react";

import { ChangeStartingPointDialog } from "@/components/incident/ChangeStartingPointDialog";
import { SelectionDetailBadge } from "@/components/incident/SelectionDetailBadge";
import { InvestigationProgressConfirmDialog } from "@/components/investigation/InvestigationProgressConfirmDialog";
import { ProblemDescriptionPanel } from "@/components/investigation/ProblemDescriptionPanel";
import { useConfirmIfInvestigationProgress } from "@/hooks/useConfirmIfInvestigationProgress";
import { useNavigation } from "@/hooks/useNavigation";
import { cn } from "@/lib/utils";
import {
	buildIntakeSelectionFromAsset,
	buildIntakeSelectionFromNotification,
} from "@/services/intakeSelection";
import type { AssetSummary } from "@/types/asset";
import type {
	StartingPointData,
	StartingPointNotification,
} from "@/types/startingPoint";

export interface InvestigationStartingPointBlockProps {
	asset: AssetSummary;
	problemDescription: string;
	notification?: StartingPointNotification;
	trailing?: ReactNode;
}

export function InvestigationStartingPointBlock({
	asset,
	problemDescription,
	notification,
	trailing,
}: InvestigationStartingPointBlockProps) {
	const { startingPoint, updateStartingPoint } = useNavigation();
	const [editDialogOpen, setEditDialogOpen] = useState(false);

	const openEditDialog = useCallback(() => {
		setEditDialogOpen(true);
	}, []);

	const {
		confirmOpen: confirmChangeOpen,
		setConfirmOpen: setConfirmChangeOpen,
		trigger: handleChangeSelection,
		confirm: handleConfirmChange,
	} = useConfirmIfInvestigationProgress(openEditDialog);

	const handleSaveStartingPoint = (next: StartingPointData) => {
		void updateStartingPoint(next);
	};

	const assetDisplay = buildIntakeSelectionFromAsset(
		{
			space: asset.space,
			externalId: asset.externalId,
			name: asset.name,
			description: asset.description ?? "",
		},
		{ fullWidth: true }
	);

	return (
		<>
			<div className="flex flex-col gap-4">
				<div className="flex flex-col gap-2">
					<div className="flex justify-end">
						<Button
							type="button"
							variant="ghost"
							size="sm"
							onClick={handleChangeSelection}
							className="shrink-0"
						>
							<IconPencil className="h-4 w-4" aria-hidden />
							Edit starting point
						</Button>
					</div>
					<div className="flex flex-col gap-2">
						<div
							className={cn(
								"grid gap-2",
								notification ? "grid-cols-1 sm:grid-cols-2" : "grid-cols-1"
							)}
							data-testid="starting-point-selection-grid"
						>
							{notification ? (
								<SelectionDetailBadge
									{...buildIntakeSelectionFromNotification(notification)}
									fullWidth
								/>
							) : null}
							<SelectionDetailBadge {...assetDisplay} fullWidth />
						</div>
						{trailing && <div>{trailing}</div>}
					</div>
				</div>
				<ProblemDescriptionPanel description={problemDescription} />
			</div>

			<InvestigationProgressConfirmDialog
				open={confirmChangeOpen}
				onOpenChange={setConfirmChangeOpen}
				onConfirm={handleConfirmChange}
			/>

			{editDialogOpen && startingPoint && (
				<ChangeStartingPointDialog
					open={editDialogOpen}
					onOpenChange={setEditDialogOpen}
					startingPoint={startingPoint}
					onSave={handleSaveStartingPoint}
				/>
			)}
		</>
	);
}
