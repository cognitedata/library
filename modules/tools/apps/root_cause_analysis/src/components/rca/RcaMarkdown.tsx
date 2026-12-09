import { MessageResponse } from "@cognite/aura/components/message";

import { RCA_REPORT_MARKDOWN_COMPONENTS } from "@/components/rca/rcaReportMarkdownComponents";
import {
	type SourceRefInstance,
	ValidSourceRefsProvider,
} from "@/components/rca/SourceRefLink";
import type { DataRetrievalRefResourceId } from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";

export interface RcaMarkdownProps {
	children: string;
	instances: Partial<
		Record<DataRetrievalRefResourceId, readonly SourceRefInstance[]>
	>;
	relatedAssets: readonly RelatedAssetRef[];
	sessionKey: string | null;
}

export function RcaMarkdown({
	children,
	instances,
	relatedAssets,
	sessionKey,
}: RcaMarkdownProps) {
	return (
		<ValidSourceRefsProvider
			instances={instances}
			relatedAssets={relatedAssets}
			sessionKey={sessionKey}
		>
			<MessageResponse components={RCA_REPORT_MARKDOWN_COMPONENTS}>
				{children}
			</MessageResponse>
		</ValidSourceRefsProvider>
	);
}
