/**
 * Asset classes configuration section – list, add, edit, delete.
 */

import { Alert, AlertDescription } from "@cognite/aura/components";
import { useState } from "react";
import type { ConfigData } from "../../types";
import { AssetClassesTable } from "./AssetClassesTable";
import { AddAssetClassForm } from "./AssetClassForms";
import { NameDeleteDialog } from "./NameDeleteDialog";

interface AssetClassesSectionProps {
	config: ConfigData;
	setConfig: React.Dispatch<React.SetStateAction<ConfigData>>;
	editingAssetClass: string | null;
	setEditingAssetClass: (v: string | null) => void;
}

export function AssetClassesSection({
	config,
	setConfig,
	editingAssetClass,
	setEditingAssetClass,
}: AssetClassesSectionProps) {
	const assetClasses = config.asset_classes ?? [];
	const [deleteTarget, setDeleteTarget] = useState<string | null>(null);
	const [editError, setEditError] = useState<string | null>(null);

	const handleConfirmDelete = () => {
		if (!deleteTarget) return;
		const next = (config.asset_classes ?? []).filter(
			(a) => a.name !== deleteTarget
		);
		const updatedFailureModes = (config.failure_modes ?? []).map((fm) => ({
			...fm,
			relevant_asset_classes: fm.relevant_asset_classes.filter(
				(c) => c !== deleteTarget
			),
		}));
		setConfig((prev) => ({
			...prev,
			asset_classes: next,
			failure_modes: updatedFailureModes,
		}));
		setDeleteTarget(null);
	};

	return (
		<div className="flex flex-col gap-4">
			<p className="text-sm text-muted-foreground">
				Asset classes used to filter failure modes.
			</p>

			{assetClasses.length === 0 ? (
				<div className="rounded-lg border border-dashed border-border bg-muted/30 py-8 px-4 text-center">
					<p className="text-sm text-muted-foreground">
						No asset classes configured yet. Add one below.
					</p>
				</div>
			) : (
				<AssetClassesTable
					assetClasses={assetClasses}
					editingAssetClass={editingAssetClass}
					onSave={(currentName, name, description) => {
						const isDuplicate = assetClasses.some(
							(a) =>
								a.name !== currentName &&
								a.name.toLowerCase() === name.toLowerCase()
						);
						if (isDuplicate) {
							setEditError(`Asset class "${name}" already exists.`);
							return;
						}
						setEditError(null);
						const updatedAssetClasses = (config.asset_classes ?? []).map((a) =>
							a.name === currentName
								? { ...a, name, description: description || null }
								: a
						);
						const updatedFailureModes = (config.failure_modes ?? []).map(
							(fm) => ({
								...fm,
								relevant_asset_classes: fm.relevant_asset_classes.map((c) =>
									c === currentName ? name : c
								),
							})
						);
						setConfig((prev) => ({
							...prev,
							asset_classes: updatedAssetClasses,
							failure_modes: updatedFailureModes,
						}));
						setEditingAssetClass(null);
					}}
					onCancelEdit={() => {
						setEditError(null);
						setEditingAssetClass(null);
					}}
					onStartEdit={setEditingAssetClass}
					onRequestDelete={setDeleteTarget}
				/>
			)}

			{editError && (
				<Alert variant="warning" aria-live="polite">
					<AlertDescription>{editError}</AlertDescription>
				</Alert>
			)}

			<AddAssetClassForm
				onAdd={(name, description) => {
					if ((config.asset_classes ?? []).some((ac) => ac.name === name))
						return;
					const next = [
						...(config.asset_classes ?? []),
						{ name, description, externalId: null },
					];
					setConfig((prev) => ({ ...prev, asset_classes: next }));
				}}
			/>

			<NameDeleteDialog
				title="Delete asset class?"
				name={deleteTarget}
				onOpenChange={(open) => {
					if (!open) setDeleteTarget(null);
				}}
				onConfirm={handleConfirmDelete}
			/>
		</div>
	);
}
