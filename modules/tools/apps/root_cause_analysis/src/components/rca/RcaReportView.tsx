import { Button } from "@cognite/aura/components/button";
import { MessageResponse } from "@cognite/aura/components/message";
import {
	IconLayoutSidebar,
	IconRefresh,
	IconSparkles,
} from "@tabler/icons-react";

import { DevAgentConversationButton } from "@/components/dev/DevAgentConversationButton";
import { RCA_REPORT_MARKDOWN_COMPONENTS } from "@/components/rca/rcaReportMarkdownComponents";
import {
	type SourceRefInstance,
	ValidSourceRefsProvider,
} from "@/components/rca/SourceRefLink";
import type { AgentConversationMessage } from "@/services/agent/agentChat";
import type { DataRetrievalRefResourceId } from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";

export interface RcaReportViewProps {
	rcaText: string | undefined;
	isCauseMapOpen: boolean;
	onOpenCauseMap: () => void;
	conversation: AgentConversationMessage[] | null | undefined;
	canAskAtlas: boolean;
	isAskAtlasOpening: boolean;
	askAtlasReady: boolean;
	askAtlasError: Error | null;
	onAskAtlas: () => Promise<void> | void;
	onRetry: () => void;
	sourceRefInstances: Partial<
		Record<DataRetrievalRefResourceId, readonly SourceRefInstance[]>
	>;
	relatedAssets: readonly RelatedAssetRef[];
	sessionKey: string | null;
}

export function RcaReportView({
	rcaText,
	isCauseMapOpen,
	onOpenCauseMap,
	conversation,
	canAskAtlas,
	isAskAtlasOpening,
	askAtlasReady,
	askAtlasError,
	onAskAtlas,
	onRetry,
	sourceRefInstances,
	relatedAssets,
	sessionKey,
}: RcaReportViewProps) {
	return (
		<main
			data-testid="rca-report-scroll-region"
			className="min-h-0 flex-1 overflow-y-auto p-6"
		>
			<div className="mx-auto max-w-4xl">
				{rcaText && (
					<div className="mb-3 flex flex-wrap items-center justify-between gap-2">
						{!isCauseMapOpen && (
							<Button variant="secondary" onClick={onOpenCauseMap}>
								<IconLayoutSidebar className="mr-2 h-4 w-4" aria-hidden />
								Cause map details
							</Button>
						)}
						<div className="ml-auto flex flex-wrap items-center gap-2">
							<DevAgentConversationButton
								conversation={conversation}
								title="RCA analysis conversation"
							/>
							{canAskAtlas && (
								<Button
									variant="secondary"
									onClick={() => void onAskAtlas()}
									disabled={isAskAtlasOpening || !askAtlasReady}
									title={
										askAtlasReady
											? "Open Atlas to discuss this RCA draft"
											: "A completed RCA draft is required before opening Atlas"
									}
								>
									<IconSparkles className="mr-2 h-4 w-4" aria-hidden />
									Ask Atlas
								</Button>
							)}
							<Button variant="secondary" onClick={onRetry}>
								<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
								Re-run analysis
							</Button>
						</div>
					</div>
				)}
				{askAtlasError && (
					<p className="mb-3 text-sm text-destructive" role="alert">
						{askAtlasError.message}
					</p>
				)}
				<div className="rounded-lg border border-border bg-background p-6">
					{rcaText ? (
						<div className="prose prose-sm max-w-none text-foreground/90">
							<ValidSourceRefsProvider
								instances={sourceRefInstances}
								relatedAssets={relatedAssets}
								sessionKey={sessionKey}
							>
								<MessageResponse components={RCA_REPORT_MARKDOWN_COMPONENTS}>
									{rcaText}
								</MessageResponse>
							</ValidSourceRefsProvider>
						</div>
					) : (
						<p className="py-8 text-center text-sm text-muted-foreground">
							No analysis results available.
						</p>
					)}
				</div>
			</div>
		</main>
	);
}
