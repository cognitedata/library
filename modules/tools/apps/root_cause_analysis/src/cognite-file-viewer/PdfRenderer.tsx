import pdfWorker from "pdfjs-dist/build/pdf.worker.min.mjs?url";
import { useMemo } from "react";
import { Document, Page, pdfjs } from "react-pdf";
import "react-pdf/dist/Page/TextLayer.css";
import "react-pdf/dist/Page/AnnotationLayer.css";

import { DocumentAnnotationOverlay } from "./DocumentAnnotationOverlay";
import { PanZoomViewport } from "./PanZoomViewport";
import type { CogniteFileViewerProps } from "./types";
import { useDocumentAnnotations } from "./useDocumentAnnotations";
import { usePdfViewport } from "./usePdfViewport";

let pdfWorkerConfigured = false;

/** Configure pdf.js worker on first browser render (not at module load — avoids Node test errors). */
function ensurePdfWorkerConfigured(): void {
	if (pdfWorkerConfigured || typeof window === "undefined") {
		return;
	}
	// Let pdf.js own the worker singleton — workerPort is torn down on Document
	// unmount and races PDFWorker.create when the file prop changes quickly.
	pdfjs.GlobalWorkerOptions.workerSrc = pdfWorker;
	pdfWorkerConfigured = true;
}

const PDF_LOAD_ERROR = new Error("Failed to load PDF");

interface PdfRendererProps
	extends Omit<
		CogniteFileViewerProps,
		"source" | "className" | "style" | "renderUnsupported"
	> {
	url?: string;
	pdfData?: Uint8Array;
	instanceId?: { space: string; externalId: string };
}

export function PdfRenderer(props: PdfRendererProps) {
	ensurePdfWorkerConfigured();

	const {
		url,
		pdfData,
		instanceId,
		client,
		showAnnotations = true,
		renderLoading,
		renderError,
	} = props;

	const {
		currentZoom,
		effectivePan,
		viewportRef,
		cursor,
		currentPage,
		pageDims,
		baseWidth,
		pageWrapperRef,
		handleLoadSuccess,
	} = usePdfViewport(props);

	const annotationsEnabled = showAnnotations && instanceId !== undefined;

	const { annotations } = useDocumentAnnotations(
		client,
		instanceId,
		currentPage,
		{ enabled: annotationsEnabled }
	);

	const pdfFile = pdfData ?? url;
	const documentFile = useMemo(
		() => (pdfData ? { data: pdfData } : url),
		[pdfData, url]
	);
	const documentKey = useMemo(
		() => url ?? (pdfData ? `pdf-data:${pdfData.byteLength}` : ""),
		[url, pdfData]
	);

	if (!pdfFile) {
		return renderError(new Error("No PDF source resolved"));
	}

	return (
		<PanZoomViewport
			viewportRef={viewportRef}
			currentZoom={currentZoom}
			cursor={cursor}
			effectivePan={effectivePan}
			contentRef={pageWrapperRef}
			contentStyle={{ position: "relative" }}
			style={{ height: "100%" }}
			wrapContent={(content) => (
				<Document
					key={documentKey}
					file={documentFile}
					onLoadSuccess={handleLoadSuccess}
					loading={renderLoading()}
					error={renderError(PDF_LOAD_ERROR)}
				>
					{content}
				</Document>
			)}
		>
			<Page
				pageNumber={currentPage}
				width={baseWidth}
				scale={currentZoom}
				rotate={0}
			/>
			{annotationsEnabled && pageDims.width > 0 && annotations.length > 0 && (
				<DocumentAnnotationOverlay
					annotations={annotations}
					containerWidth={pageDims.width}
					containerHeight={pageDims.height}
				/>
			)}
		</PanZoomViewport>
	);
}
