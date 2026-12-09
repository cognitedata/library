import type { ReactNode } from "react";

import { EvidenceRow } from "@/components/evidence/EvidenceRow";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import {
	buildEvidencePreviewTarget,
	type InstanceRef,
} from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";
import type { EvidenceKind } from "@/utils/curateEvidence";
import { getEvidencePreviewFusionUrl } from "@/utils/evidenceFusionUrl";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

export interface EvidenceRowListProps {
	items: Array<InstanceRef | RelatedAssetRef>;
	kind: EvidenceKind;
	cacheKey: string;
	renderIcon: (item: InstanceRef | RelatedAssetRef) => ReactNode;
	previewLayout: "external" | "inline";
	allowCuration: boolean;
	viewModel: EvidenceWorkbenchViewModel;
}

export function EvidenceRowList({
	items,
	kind,
	cacheKey,
	renderIcon,
	previewLayout,
	allowCuration,
	viewModel,
}: EvidenceRowListProps) {
	return (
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
							allowCuration ? () => viewModel.removeItem(kind, key) : undefined
						}
						onRestore={
							allowCuration ? () => viewModel.restoreItem(kind, key) : undefined
						}
						previewTarget={previewTarget}
						previewLayout={previewLayout}
						fusionUrl={fusionUrl}
					/>
				);
			})}
		</ul>
	);
}
