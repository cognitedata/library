import { useCallback, useEffect, useRef, useState } from "react";
import type { PageCallback } from "react-pdf/dist/shared/types.js";
import { useOnValueChange } from "@/hooks/useOnValueChange";

import type { CogniteFileViewerProps } from "./types";
import { computeBaseWidth, useViewport } from "./useViewport";

export interface UsePdfViewportOptions
	extends Pick<
		CogniteFileViewerProps,
		| "zoom"
		| "onZoomChange"
		| "panOffset"
		| "onPanChange"
		| "minZoom"
		| "maxZoom"
		| "fitMode"
		| "width"
		| "page"
		| "onPageChange"
		| "onDocumentLoad"
	> {
	enableZoom?: boolean;
	enablePan?: boolean;
}

export interface PdfViewportState {
	currentZoom: number;
	effectivePan: { x: number; y: number };
	viewportRef: (node: HTMLDivElement | null) => void;
	cursor: string;
	currentPage: number;
	pageDims: { width: number; height: number };
	pageNaturalSize: { width: number; height: number } | null;
	baseWidth: number | undefined;
	pageWrapperRef: (node: HTMLDivElement | null) => void;
	handlePageLoadSuccess: (page: PageCallback) => void;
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
		width,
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

	const [pageDims, setPageDims] = useState({ width: 0, height: 0 });
	const pageObserverRef = useRef<ResizeObserver | null>(null);

	const pageWrapperRef = useCallback((node: HTMLDivElement | null) => {
		if (pageObserverRef.current) {
			pageObserverRef.current.disconnect();
			pageObserverRef.current = null;
		}
		if (node) {
			const measure = () => {
				const w = node.clientWidth;
				const h = node.clientHeight;
				setPageDims((prev) =>
					prev.width === w && prev.height === h ? prev : { width: w, height: h }
				);
			};
			const observer = new ResizeObserver(measure);
			observer.observe(node);
			measure();
			pageObserverRef.current = observer;
		}
	}, []);

	useEffect(() => {
		return () => {
			pageObserverRef.current?.disconnect();
			pageObserverRef.current = null;
		};
	}, []);

	const [pageNaturalSize, setPageNaturalSize] = useState<{
		width: number;
		height: number;
	} | null>(null);

	const handlePageLoadSuccess = useCallback((page: PageCallback) => {
		const { originalWidth: w, originalHeight: h } = page;
		if (w && h) setPageNaturalSize({ width: w, height: h });
	}, []);

	const baseWidth = computeBaseWidth(
		fitMode,
		width,
		containerDims,
		pageNaturalSize
	);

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
		pageNaturalSize,
		baseWidth,
		pageWrapperRef,
		handlePageLoadSuccess,
		handleLoadSuccess,
	};
}
