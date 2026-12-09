import type { MouseEvent, RefObject } from "react";

import { ResizeHandle } from "@/components/layout/ResizeHandle";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useResizablePanel } from "@/hooks/useResizablePanel";
import { cn } from "@/lib/utils";
import { EvidencePreviewChrome } from "./EvidencePreviewChrome";

export interface EvidencePreviewResizeController {
	width: number;
	resizeRef: RefObject<HTMLButtonElement | null>;
	startResize: (event: MouseEvent) => void;
	onResizeBy: (deltaPx: number) => void;
	isResizing: boolean;
}

export interface EvidencePreviewPanelProps {
	resizeController?: EvidencePreviewResizeController;
	onClose?: () => void;
	className?: string;
	handleClassName?: string;
	handleActiveClassName?: string;
}

export function EvidencePreviewPanel({
	resizeController,
	onClose,
	className,
	handleClassName = "hover:bg-primary/30",
	handleActiveClassName = "bg-primary/40",
}: EvidencePreviewPanelProps = {}) {
	const { preview, closePreview } = useEvidencePreview();
	const internalResize = useResizablePanel({
		minWidth: 320,
		maxWidth: 720,
		defaultWidth: 420,
		storageKey: "evidence-preview-panel-width",
		resizeFrom: "left",
	});

	if (!preview) return null;

	const width = resizeController
		? resizeController.width
		: internalResize.width;
	const resizeRef = resizeController
		? resizeController.resizeRef
		: internalResize.resizeRef;
	const startResize = resizeController
		? resizeController.startResize
		: internalResize.startResize;
	const onResizeBy = resizeController
		? resizeController.onResizeBy
		: internalResize.resizeBy;
	const isResizing = resizeController
		? resizeController.isResizing
		: internalResize.isResizing;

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
				onResizeBy={onResizeBy}
				className={handleClassName}
				activeClassName={handleActiveClassName}
			/>
			<EvidencePreviewChrome
				preview={preview}
				onClose={onClose ?? closePreview}
				className="px-4 py-3"
			/>
		</aside>
	);
}
