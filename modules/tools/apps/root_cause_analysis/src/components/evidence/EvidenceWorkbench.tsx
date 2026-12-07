import type { ReactNode } from "react";

import { ShowRemovedEvidenceControl } from "@/components/evidence/EvidenceCurationControls";
import { resolveEvidenceTabUi } from "@/components/evidence/evidenceTabUi";
import { FilesByCategoryList } from "@/components/evidence/FilesByCategoryList";
import { FlatEvidenceList } from "@/components/evidence/FlatEvidenceList";
import type { EvidenceTab } from "@/hooks/useEvidencePreview";
import { useEvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import { cn } from "@/lib/utils";
import {
	getRefResourceDefByTabKind,
	type ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import {
	evidenceTabToSourceRefType,
	getSourceRefBadgeIconClassName,
} from "@/services/sourceRefBadgeStyles";
import type { RelatedAssetRef } from "@/types/evidence";

export type { EvidenceTab };

export interface EvidenceWorkbenchProps {
	cacheKey: string;
	evidence: ParsedEvidence;
	activeTab: EvidenceTab;
	showRemoved?: boolean;
	onShowRemovedChange?: (showRemoved: boolean) => void;
	previewLayout?: "external" | "inline";
	allowCuration?: boolean;
}

export function EvidenceWorkbench({
	cacheKey,
	evidence,
	activeTab,
	showRemoved = false,
	onShowRemovedChange,
	previewLayout = "external",
	allowCuration = true,
}: EvidenceWorkbenchProps) {
	const viewModel = useEvidenceWorkbenchViewModel({
		cacheKey,
		evidence,
		activeTab,
		showRemoved,
	});

	const listProps = { cacheKey, previewLayout, allowCuration, viewModel };
	const activeTabIconClassName = cn(
		"size-4",
		getSourceRefBadgeIconClassName(evidenceTabToSourceRefType(activeTab))
	);
	const showRemovedControl =
		viewModel.activeTabRemovedCount > 0 && onShowRemovedChange ? (
			<ShowRemovedEvidenceControl
				showRemoved={showRemoved}
				onChange={onShowRemovedChange}
			/>
		) : null;

	let tabContent: ReactNode;
	if (activeTab === "assets") {
		const tabUi = resolveEvidenceTabUi("assets");
		tabContent = (
			<FlatEvidenceList
				items={viewModel.displayEvidence.assets}
				allItems={evidence.assets}
				kind="assets"
				emptyLabel={tabUi.emptyLabel}
				renderIcon={(item) => {
					const relatedAsset = item as RelatedAssetRef;
					return (
						<tabUi.icon
							className={cn(
								"size-4",
								getSourceRefBadgeIconClassName(relatedAsset.type)
							)}
							aria-hidden
							data-type={relatedAsset.type}
						/>
					);
				}}
				curationAction={showRemovedControl}
				{...listProps}
			/>
		);
	} else {
		const def = getRefResourceDefByTabKind(activeTab);
		if (!def) {
			return null;
		}

		const tabUi = resolveEvidenceTabUi(activeTab);

		if (
			"customPluginId" in def.preview &&
			def.preview.customPluginId === "file"
		) {
			tabContent = (
				<FilesByCategoryList allFiles={evidence[def.id]} {...listProps} />
			);
		} else {
			tabContent = (
				<FlatEvidenceList
					items={viewModel.displayEvidence[def.id]}
					allItems={evidence[def.id]}
					kind={def.id}
					emptyLabel={tabUi.emptyLabel}
					renderIcon={() => (
						<tabUi.icon className={activeTabIconClassName} aria-hidden />
					)}
					curationAction={showRemovedControl}
					{...listProps}
				/>
			);
		}
	}

	return (
		<div className="relative flex min-h-0 flex-col gap-3">
			{activeTab === "files" && showRemovedControl && (
				<div className="absolute right-0 top-0 z-10">{showRemovedControl}</div>
			)}
			<div className="min-h-0">{tabContent}</div>
		</div>
	);
}
