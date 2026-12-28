import { useCallback, useMemo } from "react";

import { RcaMarkdown } from "@/components/rca/RcaMarkdown";
import { ReportGenerationExportBar } from "@/components/rca/ReportGenerationExportBar";
import { ReportSummaryPanel } from "@/components/rca/ReportSummaryPanel";
import { EmptyStateWithAction } from "@/components/ui/EmptyStateWithAction";
import { branding } from "@/config/branding";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { useCuratedSessionEvidence } from "@/hooks/useCuratedSessionEvidence";
import { useNavigation } from "@/hooks/useNavigation";
import { useRcaCanvasExportViewModel } from "@/hooks/useRcaCanvasExportViewModel";
import {
	createEmptyParsedEvidence,
	hasAnyParsedEvidence,
} from "@/services/dataRetrievalTypes";

export function ReportGeneration() {
	const {
		activeFlow,
		selectedAsset,
		problemDescription,
		startingPoint,
		rcaCache,
		navigate,
	} = useNavigation();

	const { sessionKey, curatedEvidence, sourceRefInstances, relatedAssets } =
		useCuratedSessionEvidence();
	const rcaText = sessionKey ? rcaCache[sessionKey] : undefined;
	const evidence = curatedEvidence ?? createEmptyParsedEvidence();

	const canvasExport = useRcaCanvasExportViewModel({
		startingPoint,
		rcaText,
		evidence,
	});

	const handleOpenIndustrialCanvas = useCallback(() => {
		if (canvasExport.openResultCanvas()) {
			return;
		}

		canvasExport.startCreate();
	}, [canvasExport]);

	const hasEvidence = useMemo(() => hasAnyParsedEvidence(evidence), [evidence]);

	if (activeFlow !== "investigation" || !selectedAsset) {
		return (
			<EmptyStateWithAction
				message="Start an investigation and complete RCA analysis before exporting a report."
				actionLabel="Back to home"
				onAction={() => navigate("landing")}
			/>
		);
	}

	if (!rcaText?.trim()) {
		return (
			<EmptyStateWithAction
				message="No RCA draft is cached for this asset. Run RCA analysis first."
				actionLabel="Go to RCA analysis"
				onAction={() => navigate("analysis-rca")}
			/>
		);
	}

	const generatedAt = new Date().toLocaleString(undefined, {
		year: "numeric",
		month: "long",
		day: "numeric",
		hour: "2-digit",
		minute: "2-digit",
	});

	return (
		<div className="report-export flex min-h-[calc(100vh-8rem)] flex-col print:block print:h-auto print:min-h-0 print:overflow-visible">
			<ReportGenerationExportBar
				canvasExport={canvasExport}
				hasEvidence={hasEvidence}
				onOpenIndustrialCanvas={handleOpenIndustrialCanvas}
			/>

			<div
				data-testid="report-export-scroll-region"
				className="report-export-scroll min-h-0 flex-1 overflow-y-auto print:block print:h-auto print:min-h-0 print:max-h-none print:flex-none print:overflow-visible"
			>
				<div className="report-export-document mx-auto max-w-4xl px-6 py-8 print:max-w-none print:px-0 print:py-0">
					<article className="divide-y divide-border rounded-lg border border-border bg-background shadow-sm print:divide-gray-200 print:border-gray-300 print:bg-white print:shadow-none">
						<ReportSummaryPanel
							title={`${branding.productName} Investigation Report`}
							generatedAt={generatedAt}
							problemDescription={problemDescription}
							asset={selectedAsset}
							notification={startingPoint?.notification}
						/>

						<section className="px-6 py-6">
							<div className="prose prose-sm max-w-none text-foreground print:prose-neutral print:text-black">
								<EvidencePreviewProvider>
									<RcaMarkdown
										instances={sourceRefInstances}
										relatedAssets={relatedAssets}
										sessionKey={sessionKey}
									>
										{rcaText}
									</RcaMarkdown>
								</EvidencePreviewProvider>
							</div>
						</section>
					</article>
				</div>
			</div>
		</div>
	);
}
