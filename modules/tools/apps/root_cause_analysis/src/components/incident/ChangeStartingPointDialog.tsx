import { Button } from "@cognite/aura/components/button";
import {
	Dialog,
	DialogContent,
	DialogFooter,
	DialogHeader,
	DialogTitle,
} from "@cognite/aura/components/dialog";

import { IntakeSelectionForm } from "@/components/incident/IntakeSelectionForm";
import { useChangeStartingPointViewModel } from "@/hooks/useChangeStartingPointViewModel";
import type { StartingPointData } from "@/types/startingPoint";

export interface ChangeStartingPointDialogProps {
	open: boolean;
	onOpenChange: (open: boolean) => void;
	startingPoint: StartingPointData;
	onSave: (startingPoint: StartingPointData) => void;
}

export function ChangeStartingPointDialog({
	open,
	onOpenChange,
	startingPoint,
	onSave,
}: ChangeStartingPointDialogProps) {
	const vm = useChangeStartingPointViewModel({
		initialStartingPoint: startingPoint,
		onSave: (next) => {
			onSave(next);
			onOpenChange(false);
		},
	});

	return (
		<Dialog open={open} onOpenChange={onOpenChange}>
			<DialogContent className="max-w-xl overflow-hidden">
				<DialogHeader>
					<DialogTitle>Update Starting Point</DialogTitle>
				</DialogHeader>

				<div className="flex min-w-0 flex-col gap-5">
					<IntakeSelectionForm vm={vm} enabled={open} idPrefix="change" />
				</div>

				<DialogFooter>
					<Button variant="secondary" onClick={() => onOpenChange(false)}>
						Cancel
					</Button>
					<Button disabled={!vm.canSave} onClick={vm.saveChanges}>
						Save changes
					</Button>
				</DialogFooter>
			</DialogContent>
		</Dialog>
	);
}
