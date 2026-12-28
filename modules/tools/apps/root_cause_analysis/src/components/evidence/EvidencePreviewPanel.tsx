import { Button } from "@cognite/aura/components/button";
import { IconX } from "@tabler/icons-react";

import { EvidencePreviewContent } from "@/components/evidence/EvidencePreviewContent";
import {
	ghostIconButtonClassName,
	OpenInFusionLink,
} from "@/components/evidence/OpenInFusionLink";
import { ResizeHandle } from "@/components/layout/ResizeHandle";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useResizablePanel } from "@/hooks/useResizablePanel";
import { cn } from "@/lib/utils";
import { evidencePreviewTitle } from "@/utils/evidencePreviewTitle";
import { getEvidencePreviewFusionUrl } from "@/utils/fusionUrl";

export interface EvidencePreviewPanelProps {
	minWidth?: number;
	maxWidth?: number;
	defaultWidth?: number;
	storageKey?: string;
	onClose?: () => void;
	className?: string;
	handleClassName?: string;
	handleActiveClassName?: string;
}

export function EvidencePreviewPanel({
	minWidth = 320,
	maxWidth = 720,
	defaultWidth = 420,
	storageKey = "evidence-preview-panel-width",
	onClose,
	className,
	handleClassName = "hover:bg-primary/30",
	handleActiveClassName = "bg-primary/40",
}: EvidencePreviewPanelProps = {}) {
	const { preview, closePreview } = useEvidencePreview();
	const { width, resizeRef, startResize, resizeBy, isResizing } =
		useResizablePanel({
			minWidth,
			maxWidth,
			defaultWidth,
			storageKey,
			resizeFrom: "left",
		});

	if (!preview) return null;

	const title = evidencePreviewTitle(preview);
	const description = preview.ref.description?.trim();
	const showDescription = Boolean(description && description !== title);
	const isFilePreview = preview.kind === "file";
	const fusionUrl = getEvidencePreviewFusionUrl(preview);

	return (
		<aside
			className={cn(
				"relative flex h-full shrink-0 flex-col border-l border-border bg-background",
				className
			)}
			style={{ width }}
			aria-label="Evidence preview"
		>
			<ResizeHandle
				ref={resizeRef}
				label="Resize evidence preview"
				edge="left"
				isResizing={isResizing}
				onMouseDown={startResize}
				onResizeBy={resizeBy}
				className={handleClassName}
				activeClassName={handleActiveClassName}
			/>
			<div
				className={cn(
					"min-h-0 flex-1 px-4 py-3",
					isFilePreview ? "flex flex-col overflow-hidden" : "overflow-y-auto"
				)}
			>
				<div className="mb-2 flex items-start justify-between gap-3">
					<div className="min-w-0 flex-1">
						<p className="truncate text-sm font-semibold text-foreground">
							{title}
						</p>
						<p className="truncate text-xs text-muted-foreground">
							{preview.kind} · {preview.ref.space}:{preview.ref.externalId}
						</p>
						{showDescription && (
							<p className="mt-1 line-clamp-3 text-xs text-muted-foreground">
								{description}
							</p>
						)}
					</div>
					<div className="flex shrink-0 items-center gap-1">
						{fusionUrl ? <OpenInFusionLink href={fusionUrl} /> : null}
						<Button
							type="button"
							variant="ghost"
							size="icon"
							onClick={onClose ?? closePreview}
							aria-label="Close preview"
							className={ghostIconButtonClassName}
						>
							<IconX className="size-4" aria-hidden />
						</Button>
					</div>
				</div>
				<EvidencePreviewContent preview={preview} />
			</div>
		</aside>
	);
}
