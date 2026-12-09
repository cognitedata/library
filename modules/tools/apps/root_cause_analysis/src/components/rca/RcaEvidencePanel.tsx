import type { MouseEvent, RefObject } from "react";

import { EvidencePreviewPanel } from "@/components/evidence/EvidencePreviewPanel";

export interface RcaEvidencePanelProps {
	width: number;
	resizeRef: RefObject<HTMLButtonElement | null>;
	startResize: (event: MouseEvent) => void;
	onResizeBy: (deltaPx: number) => void;
	isResizing: boolean;
	onClose: () => void;
}

export function RcaEvidencePanel({
	width,
	resizeRef,
	startResize,
	onResizeBy,
	isResizing,
	onClose,
}: RcaEvidencePanelProps) {
	return (
		<EvidencePreviewPanel
			resizeController={{
				width,
				resizeRef,
				startResize,
				onResizeBy,
				isResizing,
			}}
			onClose={onClose}
			className="min-h-0 overflow-hidden"
			handleClassName="hover:bg-blue-400/30"
			handleActiveClassName="bg-blue-400/40"
		/>
	);
}
