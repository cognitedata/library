import { Button } from "@cognite/aura/components/button";
import { MessageResponse } from "@cognite/aura/components/message";
import { useCallback, useMemo } from "react";

import { ReportGenerationExportBar } from "@/components/rca/ReportGenerationExportBar";
import { ReportSection } from "@/components/rca/ReportSection";
import { ReportSummaryPanel } from "@/components/rca/ReportSummaryPanel";
import { RCA_REPORT_MARKDOWN_COMPONENTS } from "@/components/rca/rcaReportMarkdownComponents";
import { ValidSourceRefsProvider } from "@/components/rca/SourceRefLink";
import { branding } from "@/config/branding";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { useInvestigationSessionKey } from "@/hooks/useInvestigationSessionKey";
import { useNavigation } from "@/hooks/useNavigation";
import { useRcaCanvasExportViewModel } from "@/hooks/useRcaCanvasExportViewModel";
import {
	createEmptyParsedEvidence,
	hasAnyParsedEvidence,
	rcaSourceRefAssetsFromEvidence,
	rcaSourceRefInstancesFromEvidence,
} from "@/services/dataRetrievalTypes";
import { getCuratedEvidenceForCache } from "@/utils/curateEvidence";

export function ReportGeneration() {
	const {
		activeFlow,
		selectedAsset,
		problemDescription,
		startingPoint,
		investigationEvidenceCache,
		removedFromEvidence,
		rcaCache,
		navigate,
	} = useNavigation();

	const sessionKey = useInvestigationSessionKey();
	const rcaText = sessionKey ? rcaCache[sessionKey] : undefined;
	const rawEvidence = sessionKey
		? (investigationEvidenceCache[sessionKey] ?? createEmptyParsedEvidence())
		: createEmptyParsedEvidence();
	const evidence = sessionKey
		? getCuratedEvidenceForCache(sessionKey, rawEvidence, removedFromEvidence)
		: createEmptyParsedEvidence();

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

	const sourceRefInstances = useMemo(
		() => rcaSourceRefInstancesFromEvidence(evidence),
		[evidence]
	);

	const relatedAssets = useMemo(
		() => rcaSourceRefAssetsFromEvidence(evidence, selectedAsset),
		[evidence, selectedAsset]
	);

	const hasEvidence = useMemo(() => hasAnyParsedEvidence(evidence), [evidence]);

	if (activeFlow !== "investigation" || !selectedAsset) {
		return (
			<div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
				<p className="text-sm text-muted-foreground">
					Start an investigation and complete RCA analysis before exporting a
					report.
				</p>
				<Button variant="secondary" onClick={() => navigate("landing")}>
					Back to home
				</Button>
			</div>
		);
	}

	if (!rcaText?.trim()) {
		return (
			<div className="mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center">
				<p className="text-sm text-muted-foreground">
					No RCA draft is cached for this asset. Run RCA analysis first.
				</p>
				<Button variant="secondary" onClick={() => navigate("analysis-rca")}>
					Go to RCA analysis
				</Button>
			</div>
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
				hasAsset={Boolean(selectedAsset)}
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

						<ReportSection>
							<div className="prose prose-sm max-w-none text-foreground print:prose-neutral print:text-black">
								<EvidencePreviewProvider>
									<ValidSourceRefsProvider
										instances={sourceRefInstances}
										relatedAssets={relatedAssets}
										sessionKey={sessionKey}
									>
										<MessageResponse
											components={RCA_REPORT_MARKDOWN_COMPONENTS}
										>
											{rcaText}
										</MessageResponse>
									</ValidSourceRefsProvider>
								</EvidencePreviewProvider>
							</div>
						</ReportSection>
					</article>
				</div>
			</div>
		</div>
	);
}
