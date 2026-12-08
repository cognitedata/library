import { Button } from "@cognite/aura/components/button";
import { Loader } from "@cognite/aura/components/loader";
import {
	IconAlertCircle,
	IconArrowRight,
	IconRefresh,
} from "@tabler/icons-react";
import { useState } from "react";

import { AgentResolvingLoader } from "@/components/rca/AgentResolvingLoader";
import { RcaCauseMapSidebar } from "@/components/rca/RcaCauseMapSidebar";
import { RcaEvidencePanel } from "@/components/rca/RcaEvidencePanel";
import { RcaReportView } from "@/components/rca/RcaReportView";
import { StreamingActionBar } from "@/components/ui/StreamingText";
import { branding } from "@/config/branding";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useRCAAnalysisViewModel } from "@/hooks/useRCAAnalysisViewModel";
import { useResizablePanel } from "@/hooks/useResizablePanel";

function RCAAnalysisContent() {
	const {
		hasActiveInvestigation,
		isHydratingEvidence,
		hasRawEvidence,
		sessionKey,
		rcaText,
		conversation,
		isLoading,
		showCachedRcaLoading,
		progressMessage,
		error,
		retry,
		rcaAgentRunning,
		canAskAtlas,
		isAskAtlasOpening,
		askAtlasError,
		askAtlasReady,
		sourceRefInstances,
		relatedAssets,
		causeMapLevels,
		inspectionLevels,
		showSidePanels,
		handleExportReport,
		handleAskAtlas,
		handleRcaRetry,
		navigateToIncident,
		navigateToDataRetrieval,
	} = useRCAAnalysisViewModel();

	const [isCauseMapOpen, setIsCauseMapOpen] = useState(true);
	const { preview, closePreview } = useEvidencePreview();

	const {
		width: causeMapWidth,
		isResizing: isCauseMapResizing,
		resizeRef: causeMapResizeRef,
		startResize: startCauseMapResize,
		resizeBy: resizeCauseMapBy,
	} = useResizablePanel({
		minWidth: 260,
		maxWidth: 520,
		defaultWidth: 340,
		storageKey: "rca-causemap-sidebar-width",
		resizeFrom: "right",
	});

	const {
		width: evidenceWidth,
		isResizing: isEvidenceResizing,
		resizeRef: evidenceResizeRef,
		startResize: startEvidenceResize,
		resizeBy: resizeEvidenceBy,
	} = useResizablePanel({
		minWidth: 280,
		maxWidth: 560,
		defaultWidth: 360,
		storageKey: "rca-evidence-sidebar-width",
		resizeFrom: "left",
	});

	if (!hasActiveInvestigation) {
		return (
			<div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
				<p className="text-sm text-muted-foreground">
					Start an investigation and complete data retrieval before RCA
					analysis.
				</p>
				<Button variant="secondary" onClick={navigateToIncident}>
					Back to intake
				</Button>
			</div>
		);
	}

	if (isHydratingEvidence) {
		return (
			<div className="flex flex-1 items-center justify-center gap-3 p-8 text-sm text-muted-foreground">
				<Loader size={16} />
				Loading saved evidence…
			</div>
		);
	}

	if (!hasRawEvidence) {
		return (
			<div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
				<p className="text-sm text-muted-foreground">
					No evidence corpus cached for this asset. Run data retrieval first.
				</p>
				<Button variant="secondary" onClick={navigateToDataRetrieval}>
					Go to data retrieval
				</Button>
			</div>
		);
	}

	return (
		<div className="flex min-h-0 flex-1 flex-col overflow-hidden bg-background">
			{!isLoading && !error && rcaText && (
				<StreamingActionBar
					text="RCA draft ready for review — proceed to export when satisfied."
					className="shrink-0 bg-background px-6 py-4"
				>
					<Button onClick={handleExportReport}>
						Export &amp; share RCA
						<IconArrowRight className="ml-2 h-4 w-4" aria-hidden />
					</Button>
				</StreamingActionBar>
			)}

			<div className="flex min-h-0 flex-1 overflow-hidden px-6">
				{showSidePanels && isCauseMapOpen && (
					<RcaCauseMapSidebar
						width={causeMapWidth}
						isLoading={isLoading}
						showCachedRcaLoading={showCachedRcaLoading}
						causeMapLevels={causeMapLevels}
						inspectionLevels={inspectionLevels}
						rcaAgentRunning={rcaAgentRunning}
						resizeRef={causeMapResizeRef}
						isResizing={isCauseMapResizing}
						onStartResize={startCauseMapResize}
						onResizeBy={resizeCauseMapBy}
						onClose={() => setIsCauseMapOpen(false)}
					/>
				)}

				<div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
					{(isLoading || showCachedRcaLoading) && (
						<div className="min-h-0 flex-1 overflow-y-auto bg-background p-6">
							<div className="mx-auto flex w-full max-w-4xl flex-col">
								<div className="rounded-lg border border-border bg-background p-6">
									{showCachedRcaLoading ? (
										<div className="flex items-center justify-center gap-3 py-16 text-sm text-muted-foreground">
											<Loader size={16} />
											Loading saved RCA…
										</div>
									) : (
										<>
											<div className="animate-pulse space-y-5">
												<div className="h-4 w-2/5 rounded bg-muted/35" />
												<div className="space-y-2.5">
													<div className="h-3 w-full rounded bg-muted/25" />
													<div className="h-3 w-4/5 rounded bg-muted/25" />
												</div>
											</div>

											<AgentResolvingLoader
												message={progressMessage}
												statusMessages={[
													"Analyzing failure modes…",
													"Classifying root causes…",
													"Cross-referencing ISO 14224…",
													`Running ${branding.agent.displayName}…`,
													"Compiling RCA report…",
												]}
											/>

											<div className="animate-pulse space-y-5">
												<div className="h-4 w-1/3 rounded bg-muted/35" />
												<div className="space-y-2.5">
													<div className="h-3 w-full rounded bg-muted/25" />
													<div className="h-3 w-3/4 rounded bg-muted/25" />
												</div>
											</div>
										</>
									)}
								</div>
							</div>
						</div>
					)}

					{!isLoading && !showCachedRcaLoading && error && (
						<div className="flex min-h-0 flex-1 items-center justify-center overflow-y-auto p-8">
							<div
								role="alert"
								className="flex w-full max-w-md flex-col items-center gap-4 rounded-lg border border-destructive/30 bg-destructive/10 p-6"
							>
								<IconAlertCircle
									className="h-8 w-8 text-destructive/70"
									aria-hidden
								/>
								<p className="text-center text-sm text-muted-foreground">
									{error.message}
								</p>
								<Button variant="secondary" onClick={handleRcaRetry}>
									<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
									Retry
								</Button>
							</div>
						</div>
					)}

					{!isLoading && !showCachedRcaLoading && !error && (
						<RcaReportView
							rcaText={rcaText ?? undefined}
							isCauseMapOpen={isCauseMapOpen}
							onOpenCauseMap={() => setIsCauseMapOpen(true)}
							conversation={conversation}
							canAskAtlas={canAskAtlas}
							isAskAtlasOpening={isAskAtlasOpening}
							askAtlasReady={askAtlasReady}
							askAtlasError={askAtlasError}
							onAskAtlas={handleAskAtlas}
							onRetry={retry}
							sourceRefInstances={sourceRefInstances}
							relatedAssets={relatedAssets}
							sessionKey={sessionKey}
						/>
					)}
				</div>

				{showSidePanels && preview && (
					<RcaEvidencePanel
						width={evidenceWidth}
						resizeRef={evidenceResizeRef}
						startResize={startEvidenceResize}
						onResizeBy={resizeEvidenceBy}
						isResizing={isEvidenceResizing}
						onClose={closePreview}
					/>
				)}
			</div>
		</div>
	);
}

export function RCAAnalysis() {
	return (
		<EvidencePreviewProvider>
			<RCAAnalysisContent />
		</EvidencePreviewProvider>
	);
}
