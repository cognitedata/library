import {
	Accordion,
	AccordionContent,
	AccordionItem,
	AccordionTrigger,
} from "@cognite/aura/components/accordion";
import { Badge } from "@cognite/aura/components/badge";

import { EvidenceIncludeControl } from "@/components/evidence/EvidenceCurationControls";
import { EvidenceRowList } from "@/components/evidence/EvidenceRowList";
import { resolveEvidenceTabUi } from "@/components/evidence/evidenceTabUi";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import { cn } from "@/lib/utils";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import { getSourceRefBadgeIconClassName } from "@/services/sourceRefBadgeStyles";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

export interface FilesByCategoryListProps {
	allFiles: InstanceRef[];
	cacheKey: string;
	previewLayout: "external" | "inline";
	allowCuration: boolean;
	viewModel: EvidenceWorkbenchViewModel;
}

export function FilesByCategoryList({
	allFiles,
	cacheKey,
	previewLayout,
	allowCuration,
	viewModel,
}: FilesByCategoryListProps) {
	const { emptyLabel, icon: FileIcon } = resolveEvidenceTabUi("files");
	const fileIconClassName = cn(
		"size-4",
		getSourceRefBadgeIconClassName("file")
	);

	if (allFiles.length === 0) {
		return <p className="text-sm text-muted-foreground">{emptyLabel}</p>;
	}

	return (
		<Accordion
			type="multiple"
			value={viewModel.visibleOpenFileSections}
			onValueChange={viewModel.setOpenFileSections}
			className="space-y-4"
		>
			{viewModel.fileCategoryRows.map((row) => {
				const visibleFiles = row.files.filter((file) =>
					viewModel.visibleFileKeys.has(
						evidenceItemKey(file.space, file.externalId)
					)
				);

				return (
					<AccordionItem key={row.key} value={row.key}>
						<div className="flex items-center gap-2">
							<AccordionTrigger
								aria-label={row.label}
								className="min-w-0 flex-1"
							>
								<span className="min-w-0 truncate text-xs font-semibold uppercase tracking-wide text-(--app-header-background)">
									{row.label}
								</span>
								<Badge variant="secondary" className="shrink-0">
									{(() => {
										const selectedCount = row.files.filter(
											(file) =>
												!viewModel.isEvidenceRemoved(
													cacheKey,
													"files",
													evidenceItemKey(file.space, file.externalId)
												)
										).length;
										return selectedCount < row.files.length
											? `${selectedCount}/${row.files.length}`
											: row.files.length;
									})()}
								</Badge>
							</AccordionTrigger>
							{allowCuration && (
								<EvidenceIncludeControl
									label={row.label}
									items={row.files}
									cacheKey={cacheKey}
									kind="files"
									isEvidenceRemoved={viewModel.isEvidenceRemoved}
									onToggle={(include) =>
										viewModel.toggleItems("files", row.files, include)
									}
								/>
							)}
						</div>
						<AccordionContent>
							<EvidenceRowList
								items={visibleFiles}
								kind="files"
								cacheKey={cacheKey}
								renderIcon={() => (
									<FileIcon className={fileIconClassName} aria-hidden />
								)}
								previewLayout={previewLayout}
								allowCuration={allowCuration}
								viewModel={viewModel}
							/>
						</AccordionContent>
					</AccordionItem>
				);
			})}
		</Accordion>
	);
}
