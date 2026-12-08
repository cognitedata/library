import { Button } from "@cognite/aura/components/button";
import { Loader } from "@cognite/aura/components/loader";
import { IconDownload, IconExternalLink } from "@tabler/icons-react";

import { CanvasNameConflictDialog } from "@/components/rca/CanvasNameConflictDialog";
import { RcaCanvasExportProgressDialog } from "@/components/rca/RcaCanvasExportProgressDialog";
import { StreamingActionBar } from "@/components/ui/StreamingText";
import type { RcaCanvasExportViewModel } from "@/hooks/useRcaCanvasExportViewModel";

export interface ReportGenerationExportBarProps {
	canvasExport: RcaCanvasExportViewModel;
	hasAsset: boolean;
	hasEvidence: boolean;
	onOpenIndustrialCanvas: () => void;
}

export function ReportGenerationExportBar({
	canvasExport,
	hasAsset,
	hasEvidence,
	onOpenIndustrialCanvas,
}: ReportGenerationExportBarProps) {
	const canvasBusyLabel = canvasExport.progress?.message ?? "Creating canvas…";

	return (
		<>
			<div className="report-export-actions flex shrink-0 flex-col gap-2 bg-background px-6 py-4 print:hidden">
				<StreamingActionBar
					text="Your report is ready — download a PDF or create an industrial canvas in Fusion."
					className="gap-4"
				>
					<div className="flex flex-wrap items-center gap-2">
						<Button
							type="button"
							variant="secondary"
							onClick={() => window.print()}
						>
							<IconDownload className="mr-2 size-4" aria-hidden />
							Download PDF
						</Button>
						<Button
							type="button"
							onClick={onOpenIndustrialCanvas}
							disabled={!hasAsset || canvasExport.isBusy || !hasEvidence}
						>
							{canvasExport.isBusy ? (
								<Loader className="mr-2 size-4" aria-hidden />
							) : (
								<IconExternalLink className="mr-2 size-4" aria-hidden />
							)}
							Open in Industrial Canvas
						</Button>
					</div>
				</StreamingActionBar>

				{!hasEvidence && (
					<p className="text-xs text-muted-foreground">
						Run data retrieval first — the canvas needs files, time series, or
						related equipment to place evidence cards.
					</p>
				)}

				{canvasExport.error && (
					<p role="alert" className="text-sm text-destructive">
						{canvasExport.error.message}
						{canvasExport.result && (
							<>
								{" "}
								<a
									href={canvasExport.result.canvasLink}
									target="_blank"
									rel="noopener noreferrer"
									className="font-medium underline"
								>
									Open canvas in Fusion
								</a>
							</>
						)}
					</p>
				)}

				{canvasExport.populateWarnings.length > 0 && (
					<p className="text-sm text-amber-800">
						{canvasExport.populateWarnings.join(" ")}
					</p>
				)}
			</div>

			<RcaCanvasExportProgressDialog
				open={
					!canvasExport.isConflictDialogOpen &&
					((canvasExport.isBusy && canvasExport.progress !== null) ||
						Boolean(
							canvasExport.showOpenPrompt && canvasExport.result?.canvasLink
						))
				}
				progress={canvasExport.isBusy ? canvasExport.progress : null}
				canvasLink={
					canvasExport.showOpenPrompt ? canvasExport.result?.canvasLink : null
				}
				onOpenCanvas={canvasExport.openResultCanvas}
				onDismiss={canvasExport.dismissOpenPrompt}
			/>

			<CanvasNameConflictDialog
				open={canvasExport.isConflictDialogOpen}
				canvasName={canvasExport.defaultCanvasName ?? ""}
				conflicts={canvasExport.conflict ?? []}
				canOverwrite={canvasExport.canOverwrite}
				isBusy={canvasExport.isBusy}
				busyLabel={canvasExport.isBusy ? canvasBusyLabel : undefined}
				progress={canvasExport.isBusy ? canvasExport.progress : null}
				onOverwrite={canvasExport.confirmOverwrite}
				onCreateNewName={canvasExport.confirmNewName}
				onCancel={canvasExport.cancelConflict}
			/>
		</>
	);
}
