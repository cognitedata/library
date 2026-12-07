import type { ReactNode } from "react";

import { EvidenceIncludeControl } from "@/components/evidence/EvidenceCurationControls";
import { EvidenceRow } from "@/components/evidence/EvidenceRow";
import { resolveEvidenceTabUi } from "@/components/evidence/evidenceTabUi";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import {
	buildEvidencePreviewTarget,
	type InstanceRef,
} from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";
import type { EvidenceKind } from "@/utils/curateEvidence";
import { getEvidencePreviewFusionUrl } from "@/utils/evidenceFusionUrl";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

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
							label={
								kind === "assets"
									? "Related assets"
									: resolveEvidenceTabUi(kind).label
							}
							items={allItems}
							cacheKey={cacheKey}
							kind={kind}
							isEvidenceRemoved={viewModel.isEvidenceRemoved}
							includeAll
							showCount
							onToggle={(include) =>
								viewModel.toggleAllFlatItems(kind, allItems, include)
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
			<ul
				className="divide-y divide-border rounded-lg border"
				style={{ borderColor: "var(--border)" }}
			>
				{items.map((item) => {
					const key = evidenceItemKey(item.space, item.externalId);
					const removed =
						allowCuration && viewModel.isEvidenceRemoved(cacheKey, kind, key);
					const previewTarget = buildEvidencePreviewTarget(kind, item);
					const fusionUrl = getEvidencePreviewFusionUrl(previewTarget);

					return (
						<EvidenceRow
							key={key}
							title={item.name ?? item.externalId}
							subtitle={item.externalId}
							description={item.description}
							icon={renderIcon(item)}
							selected={viewModel.isPreviewOpen(previewTarget)}
							removed={removed}
							onSelect={() => viewModel.togglePreview(previewTarget)}
							onRemove={
								allowCuration
									? () => viewModel.removeFlatItem(kind, key)
									: undefined
							}
							onRestore={
								allowCuration
									? () => viewModel.restoreFlatItem(kind, key)
									: undefined
							}
							previewTarget={previewTarget}
							previewLayout={previewLayout}
							fusionUrl={fusionUrl}
						/>
					);
				})}
			</ul>
		</div>
	);
}
