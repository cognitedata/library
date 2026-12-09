import type { ReactNode } from "react";

import { EvidenceIncludeControl } from "@/components/evidence/EvidenceCurationControls";
import { EvidenceRowList } from "@/components/evidence/EvidenceRowList";
import { resolveEvidenceTabUi } from "@/components/evidence/evidenceTabUi";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";
import type { EvidenceKind } from "@/utils/curateEvidence";

export interface FlatEvidenceListProps {
	items: InstanceRef[] | RelatedAssetRef[];
	allItems: InstanceRef[] | RelatedAssetRef[];
	kind: EvidenceKind;
	emptyLabel: string;
	cacheKey: string;
	renderIcon: (item: InstanceRef | RelatedAssetRef) => ReactNode;
	previewLayout: "external" | "inline";
	allowCuration: boolean;
	curationAction?: ReactNode;
	viewModel: EvidenceWorkbenchViewModel;
}

export function FlatEvidenceList({
	items,
	allItems,
	kind,
	emptyLabel,
	cacheKey,
	renderIcon,
	previewLayout,
	allowCuration,
	curationAction,
	viewModel,
}: FlatEvidenceListProps) {
	if (allItems.length === 0) {
		return <p className="text-sm text-muted-foreground">{emptyLabel}</p>;
	}

	return (
		<div className="flex flex-col gap-3 px-4">
			{(allowCuration || curationAction) && (
				<div
					className="relative flex min-h-10 items-center gap-3 py-1"
					data-testid="evidence-curation-controls"
				>
					{allowCuration ? (
						<EvidenceIncludeControl
							label={resolveEvidenceTabUi(kind).label}
							items={allItems}
							cacheKey={cacheKey}
							kind={kind}
							isEvidenceRemoved={viewModel.isEvidenceRemoved}
							includeAll
							showCount
							onToggle={(include) =>
								viewModel.toggleItems(kind, allItems, include)
							}
						/>
					) : (
						<span />
					)}
					{curationAction && (
						<div className="absolute right-0 top-1/2 z-10 -translate-y-1/2">
							{curationAction}
						</div>
					)}
				</div>
			)}
			<EvidenceRowList
				items={items}
				kind={kind}
				cacheKey={cacheKey}
				renderIcon={renderIcon}
				previewLayout={previewLayout}
				allowCuration={allowCuration}
				viewModel={viewModel}
			/>
		</div>
	);
}
