import { Pencil, Trash2 } from "lucide-react";
import { Button } from "@/components/ui";
import { FailureModeEditForm } from "./FailureModeForms";

/** Row fields this table reads. Description and asset classes may be missing. */
type FailureMode = {
	name: string;
	description?: string;
	relevant_asset_classes?: string[];
	externalId?: string | null;
};

const ROW_GRID = "grid grid-cols-[2fr_2fr_2fr_2fr_72px] items-center gap-3";

interface FailureModesTableProps {
	failureModes: FailureMode[];
	editingFailureMode: string | null;
	onSave: (
		currentName: string,
		name: string,
		description: string,
		relevantAssetClasses: string[],
		externalId: string
	) => string | null;
	onCancelEdit: () => void;
	onStartEdit: (name: string) => void;
	onRequestDelete: (name: string) => void;
}

/** Presentational failure-mode list. Mutations stay in the parent section. */
export function FailureModesTable({
	failureModes,
	editingFailureMode,
	onSave,
	onCancelEdit,
	onStartEdit,
	onRequestDelete,
}: FailureModesTableProps) {
	return (
		<div className="overflow-hidden rounded-lg border border-border">
			<table className="w-full" aria-label="Failure modes">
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
							External ID
						</th>
						<th
							scope="col"
							className="text-left text-xs font-semibold uppercase tracking-wide text-muted-foreground"
						>
							Description
						</th>
						<th
							scope="col"
							className="text-left text-xs font-semibold uppercase tracking-wide text-muted-foreground"
						>
							Asset classes
						</th>
						<th scope="col" className="sr-only text-left">
							Actions
						</th>
					</tr>
				</thead>
				<tbody>
					{failureModes.map((fm, i) => (
						<tr
							key={fm.externalId ?? fm.name}
							className={`px-3 py-2 ${editingFailureMode !== fm.name ? ROW_GRID : ""} ${i < failureModes.length - 1 ? "border-b border-border" : ""}`}
						>
							{editingFailureMode === fm.name ? (
								<td colSpan={5}>
									<FailureModeEditForm
										name={fm.name}
										externalId={fm.externalId ?? ""}
										description={fm.description ?? ""}
										relevantAssetClasses={fm.relevant_asset_classes ?? []}
										onSave={(
											name,
											description,
											relevantAssetClasses,
											externalId
										) =>
											onSave(
												fm.name,
												name,
												description,
												relevantAssetClasses,
												externalId
											)
										}
										onCancel={onCancelEdit}
									/>
								</td>
							) : (
								<>
									<td className="truncate text-sm font-medium">{fm.name}</td>
									<td className="truncate font-mono text-xs text-muted-foreground">
										{fm.externalId || (
											<span className="italic opacity-50">—</span>
										)}
									</td>
									<td className="truncate text-sm text-muted-foreground">
										{fm.description || (
											<span className="italic opacity-50">—</span>
										)}
									</td>
									<td className="truncate text-sm text-muted-foreground">
										{(fm.relevant_asset_classes ?? []).join(", ") || (
											<span className="italic opacity-50">All</span>
										)}
									</td>
									<td className="flex justify-end gap-1">
										<Button
											variant="ghost"
											size="icon-sm"
											onClick={() => onStartEdit(fm.name)}
											aria-label={`Edit failure mode: ${fm.name}`}
										>
											<Pencil className="size-3.5" aria-hidden />
										</Button>
										<Button
											variant="ghost"
											size="icon-sm"
											className="text-destructive hover:text-destructive"
											onClick={() => onRequestDelete(fm.name)}
											aria-label={`Delete failure mode: ${fm.name}`}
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
