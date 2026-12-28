import type { CSSProperties, ReactNode } from "react";

interface PanZoomViewportProps {
	viewportRef: (node: HTMLDivElement | null) => void;
	currentZoom: number;
	cursor: string;
	effectivePan: { x: number; y: number };
	contentRef?: (node: HTMLDivElement | null) => void;
	contentStyle?: CSSProperties;
	style?: CSSProperties;
	wrapContent?: (content: ReactNode) => ReactNode;
	children: ReactNode;
}

export function PanZoomViewport({
	viewportRef,
	currentZoom,
	cursor,
	effectivePan,
	contentRef,
	contentStyle,
	style,
	wrapContent,
	children,
}: PanZoomViewportProps) {
	const inner = (
		<div
			ref={contentRef}
			style={{
				display: "inline-block",
				transform:
					effectivePan.x !== 0 || effectivePan.y !== 0
						? `translate(${effectivePan.x}px, ${effectivePan.y}px)`
						: undefined,
				...contentStyle,
			}}
		>
			{children}
		</div>
	);

	return (
		<div
			ref={viewportRef}
			style={{
				overflow: currentZoom > 1 ? "hidden" : "auto",
				cursor,
				...style,
			}}
		>
			{wrapContent ? wrapContent(inner) : inner}
		</div>
	);
}
