import type { ReactNode } from "react";

import { EvidenceRow } from "@/components/evidence/EvidenceRow";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import {
	buildEvidencePreviewTarget,
	type InstanceRef,
} from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";
import { instanceKey } from "@/utils/cdfDirectRef";
import type { EvidenceKind } from "@/utils/curateEvidence";

export interface EvidenceRowListProps {
	items: Array<InstanceRef | RelatedAssetRef>;
	kind: EvidenceKind;
	cacheKey: string;
	renderIcon: (item: InstanceRef | RelatedAssetRef) => ReactNode;
	viewModel: EvidenceWorkbenchViewModel;
}

export function EvidenceRowList({
	items,
	kind,
	cacheKey,
	renderIcon,
	viewModel,
}: EvidenceRowListProps) {
	return (
		<ul
			className="divide-y divide-border rounded-lg border"
			style={{ borderColor: "var(--border)" }}
		>
			{items.map((item) => {
				const key = instanceKey(item);
				const removed = viewModel.isEvidenceRemoved(cacheKey, kind, key);
				const previewTarget = buildEvidencePreviewTarget(kind, item);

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
						onRemove={() => viewModel.removeItem(kind, key)}
						onRestore={() => viewModel.restoreItem(kind, key)}
						previewTarget={previewTarget}
					/>
				);
			})}
		</ul>
	);
}
