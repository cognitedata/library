import { Button } from "@cognite/aura/components/button";

import { DevAgentConversationButton } from "@/components/dev/DevAgentConversationButton";
import {
	DataRetrievalEvidenceSection,
	dataRetrievalContentColumnStyle,
} from "@/components/evidence/DataRetrievalEvidenceSection";
import { DataRetrievalStatusSection } from "@/components/evidence/DataRetrievalStatusSection";
import { EvidencePreviewPanel } from "@/components/evidence/EvidencePreviewPanel";
import { InvestigationStartingPointBlock } from "@/components/investigation/InvestigationStartingPointBlock";
import { StartRCAButton } from "@/components/investigation/StartRCAButton";
import { StreamingActionBar } from "@/components/ui/StreamingText";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { useDataRetrievalViewModel } from "@/hooks/useDataRetrievalViewModel";

const DATA_RETRIEVAL_INSTRUCTION =
	"Review evidence, open previews, and remove items you do not want in the RCA or canvas export.";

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
	const showEvidenceSection =
		!isLoadingEvidence &&
		!error &&
		!agentsUnavailable &&
		displayEvidence &&
		curated;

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

							<DataRetrievalStatusSection
								isLoadingEvidence={isLoadingEvidence}
								loadingMessage={loadingMessage}
								agentsUnavailable={agentsUnavailable}
								agentAvailabilityIssues={agentAvailabilityIssues}
								agentAvailabilityErrorMessage={agentAvailabilityErrorMessage}
								isCheckingAgents={isCheckingAgents}
								error={error}
								isFetching={isFetching}
								agentRetrievalIncomplete={agentRetrievalIncomplete}
								onRetryAgentAvailability={onRetryAgentAvailability}
								onRetryRetrieval={onRetryRetrieval}
							/>
						</div>
					</div>

					{showEvidenceSection && (
						<DataRetrievalEvidenceSection
							contentColumnStyle={contentColumnStyle}
							sessionKey={sessionKey}
							activeTab={activeTab}
							onActiveTabChange={onActiveTabChange}
							displayEvidence={displayEvidence}
							curated={curated}
							showRemoved={showRemoved}
							onShowRemovedChange={onShowRemovedChange}
						/>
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
