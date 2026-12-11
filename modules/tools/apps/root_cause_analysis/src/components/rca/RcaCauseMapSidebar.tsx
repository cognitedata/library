import type { MouseEvent as ReactMouseEvent, RefObject } from "react";

import { ResizeHandle } from "@/components/layout/ResizeHandle";
import {
	CauseMapFiveSections,
	Iso14224Header,
} from "@/components/rca/CauseMapThinkingPanel";
import type { CauseMapLevel } from "@/stores/causeMapStore";

export interface RcaCauseMapSidebarProps {
	width: number;
	isLoading: boolean;
	showCachedRcaLoading: boolean;
	causeMapLevels: CauseMapLevel[];
	inspectionLevels: CauseMapLevel[] | null;
	rcaAgentRunning: boolean;
	resizeRef: RefObject<HTMLButtonElement | null>;
	isResizing: boolean;
	onStartResize: (e: ReactMouseEvent) => void;
	onResizeBy: (delta: number) => void;
	onClose: () => void;
}

export function RcaCauseMapSidebar({
	width,
	isLoading,
	showCachedRcaLoading,
	causeMapLevels,
	inspectionLevels,
	rcaAgentRunning,
	resizeRef,
	isResizing,
	onStartResize,
	onResizeBy,
	onClose,
}: RcaCauseMapSidebarProps) {
	const sectionsProps =
		isLoading || showCachedRcaLoading
			? {
					variant: "live" as const,
					levels: causeMapLevels,
					isLoading: true,
					rcaAgentRunning,
				}
			: inspectionLevels && inspectionLevels.length > 0
				? {
						variant: "inspect" as const,
						levels: inspectionLevels,
						isLoading: false,
						rcaAgentRunning: false,
					}
				: null;

	return (
		<div
			className="relative flex h-full min-h-0 shrink-0 flex-col overflow-hidden border-r border-border bg-muted/20"
			style={{ width }}
		>
			<Iso14224Header className="bg-muted/10" onClose={onClose} />
			<div className="min-h-0 flex-1 overflow-y-auto px-3 pt-2 pb-4">
				{sectionsProps ? (
					<section className="py-5">
						<CauseMapFiveSections {...sectionsProps} />
					</section>
				) : (
					<p className="px-1 py-4 text-xs text-muted-foreground italic">
						No cause map data.
					</p>
				)}
			</div>

			<ResizeHandle
				ref={resizeRef}
				label="Resize cause map"
				edge="right"
				isResizing={isResizing}
				onMouseDown={onStartResize}
				onResizeBy={onResizeBy}
				className="hover:bg-blue-400/30"
				activeClassName="bg-blue-400/40"
			/>
		</div>
	);
}
