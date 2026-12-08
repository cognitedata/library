import { Button } from "@cognite/aura/components/button";
import { IconArrowRight } from "@tabler/icons-react";
import { useState } from "react";

import { RcaAnalysisEmptyState } from "@/components/rca/RcaAnalysisEmptyState";
import { RcaAnalysisErrorState } from "@/components/rca/RcaAnalysisErrorState";
import { RcaAnalysisLoadingState } from "@/components/rca/RcaAnalysisLoadingState";
import { RcaCauseMapSidebar } from "@/components/rca/RcaCauseMapSidebar";
import { RcaEvidencePanel } from "@/components/rca/RcaEvidencePanel";
import { RcaReportView } from "@/components/rca/RcaReportView";
import { StreamingActionBar } from "@/components/ui/StreamingText";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useRCAAnalysisViewModel } from "@/hooks/useRCAAnalysisViewModel";
import { useResizablePanel } from "@/hooks/useResizablePanel";

function RCAAnalysisContent() {
	const vm = useRCAAnalysisViewModel();
	const [isCauseMapOpen, setIsCauseMapOpen] = useState(true);
	const { preview, closePreview } = useEvidencePreview();

	const causeMapPanel = useResizablePanel({
		minWidth: 260,
		maxWidth: 520,
		defaultWidth: 340,
		storageKey: "rca-causemap-sidebar-width",
		resizeFrom: "right",
	});

	const evidencePanel = useResizablePanel({
		minWidth: 280,
		maxWidth: 560,
		defaultWidth: 360,
		storageKey: "rca-evidence-sidebar-width",
		resizeFrom: "left",
	});

	if (!vm.hasActiveInvestigation) {
		return (
			<RcaAnalysisEmptyState
				variant="no-investigation"
				onAction={vm.navigateToIncident}
			/>
		);
	}

	if (vm.isHydratingEvidence) {
		return <RcaAnalysisEmptyState variant="hydrating" />;
	}

	if (!vm.hasRawEvidence) {
		return (
			<RcaAnalysisEmptyState
				variant="no-evidence"
				onAction={vm.navigateToDataRetrieval}
			/>
		);
	}

	return (
		<div className="flex min-h-0 flex-1 flex-col overflow-hidden bg-background">
			{!vm.isLoading && !vm.error && vm.rcaText && (
				<StreamingActionBar
					text="RCA draft ready for review — proceed to export when satisfied."
					className="shrink-0 bg-background px-6 py-4"
				>
					<Button onClick={vm.handleExportReport}>
						Export &amp; share RCA
						<IconArrowRight className="ml-2 h-4 w-4" aria-hidden />
					</Button>
				</StreamingActionBar>
			)}

			<div className="flex min-h-0 flex-1 overflow-hidden px-6">
				{vm.showSidePanels && isCauseMapOpen && (
					<RcaCauseMapSidebar
						width={causeMapPanel.width}
						isLoading={vm.isLoading}
						showCachedRcaLoading={vm.showCachedRcaLoading}
						causeMapLevels={vm.causeMapLevels}
						inspectionLevels={vm.inspectionLevels}
						rcaAgentRunning={vm.rcaAgentRunning}
						resizeRef={causeMapPanel.resizeRef}
						isResizing={causeMapPanel.isResizing}
						onStartResize={causeMapPanel.startResize}
						onResizeBy={causeMapPanel.resizeBy}
						onClose={() => setIsCauseMapOpen(false)}
					/>
				)}

				<div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
					{(vm.isLoading || vm.showCachedRcaLoading) && (
						<RcaAnalysisLoadingState
							showCachedRcaLoading={vm.showCachedRcaLoading}
							progressMessage={vm.progressMessage}
						/>
					)}

					{!vm.isLoading && !vm.showCachedRcaLoading && vm.error && (
						<RcaAnalysisErrorState
							message={vm.error.message}
							onRetry={vm.handleRcaRetry}
						/>
					)}

					{!vm.isLoading && !vm.showCachedRcaLoading && !vm.error && (
						<RcaReportView
							rcaText={vm.rcaText ?? undefined}
							isCauseMapOpen={isCauseMapOpen}
							onOpenCauseMap={() => setIsCauseMapOpen(true)}
							conversation={vm.conversation}
							canAskAtlas={vm.canAskAtlas}
							isAskAtlasOpening={vm.isAskAtlasOpening}
							askAtlasReady={vm.askAtlasReady}
							askAtlasError={vm.askAtlasError}
							onAskAtlas={vm.handleAskAtlas}
							onRetry={vm.retry}
							sourceRefInstances={vm.sourceRefInstances}
							relatedAssets={vm.relatedAssets}
							sessionKey={vm.sessionKey}
						/>
					)}
				</div>

				{vm.showSidePanels && preview && (
					<RcaEvidencePanel
						width={evidencePanel.width}
						resizeRef={evidencePanel.resizeRef}
						startResize={evidencePanel.startResize}
						onResizeBy={evidencePanel.resizeBy}
						isResizing={evidencePanel.isResizing}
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
