import { Pencil, Trash2 } from "lucide-react";
import { Button } from "@/components/ui";
import type { ConfigData } from "../../types";
import { AssetClassEditForm } from "./AssetClassForms";

type AssetClass = NonNullable<ConfigData["asset_classes"]>[number];

const ROW_GRID = "grid grid-cols-[2fr_3fr_72px] items-center gap-3";

interface AssetClassesTableProps {
	assetClasses: AssetClass[];
	editingAssetClass: string | null;
	onSave: (currentName: string, name: string, description: string) => void;
	onCancelEdit: () => void;
	onStartEdit: (name: string) => void;
	onRequestDelete: (name: string) => void;
}

/** Presentational asset-class list. Mutations stay in the parent section. */
export function AssetClassesTable({
	assetClasses,
	editingAssetClass,
	onSave,
	onCancelEdit,
	onStartEdit,
	onRequestDelete,
}: AssetClassesTableProps) {
	return (
		<div className="overflow-hidden rounded-lg border border-border">
			<table className="w-full" aria-label="Asset classes">
				<thead>
					<tr
						className={`${ROW_GRID} border-b border-border bg-muted/50 px-3 py-2`}
					>
						<th
							scope="col"
							className="text-left text-xs font-semibold uppercase tracking-wide text-muted-foreground"
						>
							Name
						</th>
						<th
							scope="col"
							className="text-left text-xs font-semibold uppercase tracking-wide text-muted-foreground"
						>
							Description
						</th>
						<th scope="col" className="sr-only text-left">
							Actions
						</th>
					</tr>
				</thead>
				<tbody>
					{assetClasses.map((ac, i) => (
						<tr
							key={ac.name}
							className={`px-3 py-2 ${editingAssetClass !== ac.name ? ROW_GRID : ""} ${i < assetClasses.length - 1 ? "border-b border-border" : ""}`}
						>
							{editingAssetClass === ac.name ? (
								<td colSpan={3}>
									<AssetClassEditForm
										name={ac.name}
										description={ac.description ?? ""}
										onSave={(name, description) =>
											onSave(ac.name, name, description)
										}
										onCancel={onCancelEdit}
									/>
								</td>
							) : (
								<>
									<td className="truncate text-sm font-medium">{ac.name}</td>
									<td className="truncate text-sm text-muted-foreground">
										{ac.description || (
											<span className="italic opacity-50">—</span>
										)}
									</td>
									<td className="flex justify-end gap-1">
										<Button
											variant="ghost"
											size="icon-sm"
											onClick={() => onStartEdit(ac.name)}
											aria-label={`Edit asset class: ${ac.name}`}
										>
											<Pencil className="size-3.5" aria-hidden />
										</Button>
										<Button
											variant="ghost"
											size="icon-sm"
											className="text-destructive hover:text-destructive"
											onClick={() => onRequestDelete(ac.name)}
											aria-label={`Delete asset class: ${ac.name}`}
										>
											<Trash2 className="size-3.5" aria-hidden />
										</Button>
									</td>
								</>
							)}
						</tr>
					))}
				</tbody>
			</table>
		</div>
	);
}
