import { Button } from "@cognite/aura/components/button";
import { Loader } from "@cognite/aura/components/loader";
import { IconAlertCircle, IconRefresh } from "@tabler/icons-react";
import type { CSSProperties } from "react";

import { DevAgentConversationButton } from "@/components/dev/DevAgentConversationButton";
import { EvidencePreviewPanel } from "@/components/evidence/EvidencePreviewPanel";
import { EvidenceTabBar } from "@/components/evidence/EvidenceTabBar";
import { EvidenceWorkbench } from "@/components/evidence/EvidenceWorkbench";
import { InvestigationStartingPointBlock } from "@/components/investigation/InvestigationStartingPointBlock";
import { StartRCAButton } from "@/components/investigation/StartRCAButton";
import { AgentAvailabilityAlert } from "@/components/layout/AgentAvailabilityAlert";
import { StreamingActionBar } from "@/components/ui/StreamingText";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { useDataRetrievalViewModel } from "@/hooks/useDataRetrievalViewModel";

const DATA_RETRIEVAL_INSTRUCTION =
	"Review evidence, open previews, and remove items you do not want in the RCA or canvas export.";

const DATA_RETRIEVAL_CONTENT_MAX_WIDTH = "72rem";

function dataRetrievalContentColumnStyle(previewOpen: boolean): CSSProperties {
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

function DataRetrievalContent() {
	const {
		hasActiveInvestigation,
		selectedAsset,
		problemDescription,
		startingPoint,
		sessionKey,
		hasPreview,
		activeTab,
		onActiveTabChange,
		showRemoved,
		onShowRemovedChange,
		displayEvidence,
		curated,
		agentConversation,
		isLoadingEvidence,
		loadingMessage,
		agentsUnavailable,
		agentAvailabilityIssues,
		agentAvailabilityErrorMessage,
		isCheckingAgents,
		error,
		isFetching,
		agentRetrievalIncomplete,
		showRcaAction,
		navigateToIncident,
		onRetryAgentAvailability,
		onRetryRetrieval,
	} = useDataRetrievalViewModel();

	if (!hasActiveInvestigation || !selectedAsset || !sessionKey) {
		return (
			<div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
				<p className="text-sm text-muted-foreground">
					Start an investigation and select an asset before gathering evidence.
				</p>
				<Button variant="secondary" onClick={navigateToIncident}>
					Back to intake
				</Button>
			</div>
		);
	}

	const contentColumnStyle = dataRetrievalContentColumnStyle(hasPreview);

	return (
		<div
			className="flex h-full min-h-0 w-full flex-col overflow-hidden"
			data-testid="data-retrieval-layout"
		>
			<div className="flex min-h-0 flex-1 overflow-hidden">
				<div
					className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden"
					data-testid="data-retrieval-main-column"
				>
					<div className="shrink-0 overflow-x-auto">
						<div
							className="mx-auto flex w-full flex-col gap-4 p-6 pb-0"
							style={contentColumnStyle}
						>
							{showRcaAction && (
								<StreamingActionBar
									text={DATA_RETRIEVAL_INSTRUCTION}
									className="shrink-0 pb-5"
								>
									<div className="flex shrink-0 items-center gap-2">
										<DevAgentConversationButton
											conversation={agentConversation}
											title="Data retrieval conversation"
										/>
										<StartRCAButton />
									</div>
								</StreamingActionBar>
							)}

							<InvestigationStartingPointBlock
								asset={selectedAsset}
								problemDescription={problemDescription}
								notification={startingPoint?.notification}
							/>

							{isLoadingEvidence && (
								<div
									role="status"
									className="flex items-center gap-3 py-12 text-sm text-muted-foreground"
								>
									<Loader size={16} aria-hidden />
									{loadingMessage}
								</div>
							)}

							{agentsUnavailable && (
								<AgentAvailabilityAlert
									title="Cannot run data retrieval agent"
									description="CDF agent access is required before evidence can be gathered for this investigation."
									issues={agentAvailabilityIssues}
									queryErrorMessage={agentAvailabilityErrorMessage}
									onRetry={onRetryAgentAvailability}
									isRetrying={isCheckingAgents}
								/>
							)}

							{!isLoadingEvidence && !agentsUnavailable && error && (
								<div
									role="alert"
									className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5"
								>
									<div className="flex items-start gap-3">
										<IconAlertCircle
											className="mt-0.5 h-5 w-5 shrink-0 text-destructive"
											aria-hidden
										/>
										<div>
											<p className="text-sm font-medium text-destructive">
												Evidence retrieval failed
											</p>
											<p className="mt-1 text-xs text-muted-foreground">
												{error.message}
											</p>
										</div>
									</div>
									<Button
										variant="secondary"
										className="self-start"
										onClick={onRetryRetrieval}
										disabled={isFetching}
									>
										<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
										Retry
									</Button>
								</div>
							)}

							{agentRetrievalIncomplete && (
								<div
									role="alert"
									className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5"
								>
									<div className="flex items-start gap-3">
										<IconAlertCircle
											className="mt-0.5 h-5 w-5 shrink-0 text-destructive"
											aria-hidden
										/>
										<div>
											<p className="text-sm font-medium text-destructive">
												Evidence retrieval did not complete
											</p>
											<p className="mt-1 text-xs text-muted-foreground">
												The data retrieval agent did not return evidence. Retry
												to run the agent again.
											</p>
										</div>
									</div>
									<Button
										variant="secondary"
										className="self-start"
										onClick={onRetryRetrieval}
										disabled={isFetching}
									>
										<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
										Retry
									</Button>
								</div>
							)}
						</div>
					</div>

					{!isLoadingEvidence &&
						!error &&
						!agentsUnavailable &&
						displayEvidence &&
						curated && (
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
						)}
				</div>
				<EvidencePreviewPanel />
			</div>
		</div>
	);
}

export function DataRetrieval() {
	return (
		<EvidencePreviewProvider>
			<DataRetrievalContent />
		</EvidencePreviewProvider>
	);
}
