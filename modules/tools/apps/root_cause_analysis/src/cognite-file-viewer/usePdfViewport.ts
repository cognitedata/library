import { useCallback, useState } from "react";
import { useOnValueChange } from "@/hooks/useOnValueChange";

import type { CogniteFileViewerProps } from "./types";
import { useElementSize } from "./useElementSize";
import { computeBaseWidth, useViewport } from "./useViewport";

export type UsePdfViewportOptions = Pick<
	CogniteFileViewerProps,
	| "zoom"
	| "onZoomChange"
	| "minZoom"
	| "maxZoom"
	| "fitMode"
	| "page"
	| "onPageChange"
	| "onDocumentLoad"
>;

export interface PdfViewportState {
	currentZoom: number;
	effectivePan: { x: number; y: number };
	viewportRef: (node: HTMLDivElement | null) => void;
	cursor: string;
	currentPage: number;
	pageDims: { width: number; height: number };
	baseWidth: number | undefined;
	pageWrapperRef: (node: HTMLDivElement | null) => void;
	handleLoadSuccess: (info: { numPages: number }) => void;
}

/** Manages PDF viewport zoom/pan, page navigation, and ResizeObserver page dimension tracking. */
export function usePdfViewport(
	options: UsePdfViewportOptions
): PdfViewportState {
	const {
		page: controlledPage,
		onPageChange,
		onDocumentLoad,
		fitMode,
	} = options;

	const {
		currentZoom,
		effectivePan,
		containerDims,
		viewportRef,
		cursor,
		handlePanChange,
	} = useViewport(options);

	const [internalPage, setInternalPage] = useState(1);
	const currentPage = controlledPage ?? internalPage;

	const handlePageChange = useCallback(
		(newPage: number) => {
			setInternalPage(newPage);
			onPageChange?.(newPage);
		},
		[onPageChange]
	);

	useOnValueChange(currentPage, () => {
		handlePanChange({ x: 0, y: 0 });
	});

	const { size: pageDims, ref: pageWrapperRef } = useElementSize();
	const baseWidth = computeBaseWidth(fitMode, containerDims);

	const handleLoadSuccess = useCallback(
		({ numPages }: { numPages: number }) => {
			onDocumentLoad?.({ numPages });
			if (currentPage > numPages) handlePageChange(1);
		},
		[onDocumentLoad, handlePageChange, currentPage]
	);

	return {
		currentZoom,
		effectivePan,
		viewportRef,
		cursor,
		currentPage,
		pageDims,
		baseWidth,
		pageWrapperRef,
		handleLoadSuccess,
	};
}
