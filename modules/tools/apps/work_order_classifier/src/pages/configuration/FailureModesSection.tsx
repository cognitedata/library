/**
 * Failure modes configuration section – list, add, edit, delete.
 */

import { useState } from "react";
import type { ConfigData, FailureMode } from "../../types";
import { AddFailureModeForm } from "./FailureModeForms";
import { FailureModesTable } from "./FailureModesTable";
import { NameDeleteDialog } from "./NameDeleteDialog";

/** Config the section reads. Missing modes and mode fields are coalesced below. */
export type FailureModesSectionConfig = Omit<ConfigData, "failure_modes"> & {
	failure_modes?: Array<
		Omit<FailureMode, "description" | "relevant_asset_classes"> & {
			description?: string;
			relevant_asset_classes?: string[];
		}
	>;
};

function storedFailureModes(
	modes: NonNullable<FailureModesSectionConfig["failure_modes"]>
): FailureMode[] {
	return modes.map((mode) => ({
		name: mode.name,
		description: mode.description ?? "",
		relevant_asset_classes: mode.relevant_asset_classes ?? [],
		externalId: mode.externalId,
	}));
}

/** Case-insensitive name / external ID clash with any mode except `ignoreName`. */
function findConflict(
	modes: NonNullable<FailureModesSectionConfig["failure_modes"]>,
	name: string,
	externalId: string,
	ignoreName?: string
): string | null {
	const others = modes.filter((m) => m.name !== ignoreName);
	if (others.some((m) => m.name.toLowerCase() === name.toLowerCase())) {
		return `Name "${name}" already exists.`;
	}
	if (
		others.some(
			(m) => (m.externalId ?? "").toLowerCase() === externalId.toLowerCase()
		)
	) {
		return `External ID "${externalId}" is already used.`;
	}
	return null;
}

interface FailureModesSectionProps {
	config: FailureModesSectionConfig;
	setConfig: React.Dispatch<React.SetStateAction<ConfigData>>;
	editingFailureMode: string | null;
	setEditingFailureMode: (v: string | null) => void;
}

export function FailureModesSection({
	config,
	setConfig,
	editingFailureMode,
	setEditingFailureMode,
}: FailureModesSectionProps) {
	const failureModes = config.failure_modes ?? [];
	const [deleteTarget, setDeleteTarget] = useState<string | null>(null);

	const handleConfirmDelete = () => {
		if (!deleteTarget) return;
		const next = storedFailureModes(
			failureModes.filter((m) => m.name !== deleteTarget)
		);
		setConfig((prev) => ({ ...prev, failure_modes: next }));
		setDeleteTarget(null);
	};

	return (
		<div className="flex flex-col gap-4">
			<p className="text-sm text-muted-foreground">
				Failure modes used for classification. Optionally restrict by asset
				class.
			</p>

			{failureModes.length === 0 ? (
				<div className="rounded-lg border border-dashed border-border bg-muted/30 py-8 px-4 text-center">
					<p className="text-sm text-muted-foreground">
						No failure modes configured yet. Add one below.
					</p>
				</div>
			) : (
				<FailureModesTable
					failureModes={failureModes}
					editingFailureMode={editingFailureMode}
					onSave={(
						currentName,
						name,
						description,
						relevantAssetClasses,
						externalId
					) => {
						const conflict = findConflict(
							failureModes,
							name,
							externalId,
							currentName
						);
						if (conflict) return conflict;
						const next = storedFailureModes(
							failureModes.map((m) =>
								m.name === currentName
									? {
											...m,
											name,
											description,
											relevant_asset_classes: relevantAssetClasses,
											externalId,
										}
									: m
							)
						);
						setConfig((prev) => ({ ...prev, failure_modes: next }));
						setEditingFailureMode(null);
						return null;
					}}
					onCancelEdit={() => setEditingFailureMode(null)}
					onStartEdit={setEditingFailureMode}
					onRequestDelete={setDeleteTarget}
				/>
			)}

			<AddFailureModeForm
				onAdd={(name, description, relevantAssetClasses, externalId) => {
					const conflict = findConflict(failureModes, name, externalId);
					if (conflict) return conflict;
					const next = storedFailureModes([
						...failureModes,
						{
							name,
							description,
							relevant_asset_classes: relevantAssetClasses,
							externalId,
						},
					]);
					setConfig((prev) => ({ ...prev, failure_modes: next }));
					return null;
				}}
			/>

			<NameDeleteDialog
				title="Delete failure mode?"
				name={deleteTarget}
				onOpenChange={(open) => {
					if (!open) setDeleteTarget(null);
				}}
				onConfirm={handleConfirmDelete}
			/>
		</div>
	);
}
