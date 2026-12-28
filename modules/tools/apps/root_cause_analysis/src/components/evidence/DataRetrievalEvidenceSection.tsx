import type { CSSProperties } from "react";

import { EvidenceTabBar } from "@/components/evidence/EvidenceTabBar";
import {
	type EvidenceTab,
	EvidenceWorkbench,
} from "@/components/evidence/EvidenceWorkbench";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";

const DATA_RETRIEVAL_CONTENT_MAX_WIDTH = "72rem";

export function dataRetrievalContentColumnStyle(
	previewOpen: boolean
): CSSProperties {
	return previewOpen
		? {
				width: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
				maxWidth: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
				minWidth: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
			}
		: {
				width: "100%",
				maxWidth: DATA_RETRIEVAL_CONTENT_MAX_WIDTH,
			};
}

export interface DataRetrievalEvidenceSectionProps {
	contentColumnStyle: CSSProperties;
	sessionKey: string;
	activeTab: EvidenceTab;
	onActiveTabChange: (tab: EvidenceTab) => void;
	displayEvidence: ParsedEvidence;
	curated: ParsedEvidence;
	showRemoved: boolean;
	onShowRemovedChange: (showRemoved: boolean) => void;
}

export function DataRetrievalEvidenceSection({
	contentColumnStyle,
	sessionKey,
	activeTab,
	onActiveTabChange,
	displayEvidence,
	curated,
	showRemoved,
	onShowRemovedChange,
}: DataRetrievalEvidenceSectionProps) {
	return (
		<div className="min-h-0 flex-1 overflow-x-auto overflow-hidden px-6 pb-6 pt-4">
			<div
				className="mx-auto flex h-full min-h-0 w-full flex-col"
				style={contentColumnStyle}
			>
				<div className="flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border border-border">
					<EvidenceTabBar
						activeTab={activeTab}
						onActiveTabChange={onActiveTabChange}
						evidence={curated}
					/>
					<div className="min-h-0 flex-1 overflow-y-auto p-4">
						<EvidenceWorkbench
							cacheKey={sessionKey}
							evidence={displayEvidence}
							activeTab={activeTab}
							showRemoved={showRemoved}
							onShowRemovedChange={onShowRemovedChange}
						/>
					</div>
				</div>
			</div>
		</div>
	);
}
