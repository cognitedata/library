import pdfWorker from "pdfjs-dist/build/pdf.worker.min.mjs?url";
import { useMemo } from "react";
import { Document, Page, pdfjs } from "react-pdf";
import "react-pdf/dist/Page/TextLayer.css";
import "react-pdf/dist/Page/AnnotationLayer.css";

import { DocumentAnnotationOverlay } from "./DocumentAnnotationOverlay";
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

function DefaultLoading() {
	return <div style={{ padding: 16, color: "#666" }}>Loading file...</div>;
}

function DefaultError({ error }: { error: Error }) {
	return (
		<div style={{ padding: 16, color: "#c00" }}>
			Failed to load file: {error.message}
		</div>
	);
}

export interface PdfRendererProps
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
		onAnnotationClick,
		onAnnotationHover,
		renderAnnotationTooltip,
		rotation = 0,
		onLoadProgress,
		renderLoading,
		renderError,
		renderOverlay,
	} = props;

	const {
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
		return renderError ? (
			renderError(new Error("No PDF source resolved"))
		) : (
			<DefaultError error={new Error("No PDF source resolved")} />
		);
	}

	return (
		<div
			ref={viewportRef}
			style={{
				overflow: currentZoom > 1 ? "hidden" : "auto",
				cursor,
				height: "100%",
			}}
		>
			<Document
				key={documentKey}
				file={documentFile}
				onLoadSuccess={handleLoadSuccess}
				onLoadProgress={onLoadProgress}
				loading={renderLoading ? renderLoading() : <DefaultLoading />}
				error={
					renderError ? (
						renderError(PDF_LOAD_ERROR)
					) : (
						<DefaultError error={PDF_LOAD_ERROR} />
					)
				}
			>
				<div
					ref={pageWrapperRef}
					style={{
						position: "relative",
						display: "inline-block",
						transform:
							effectivePan.x !== 0 || effectivePan.y !== 0
								? `translate(${effectivePan.x}px, ${effectivePan.y}px)`
								: undefined,
					}}
				>
					<Page
						pageNumber={currentPage}
						width={baseWidth}
						scale={currentZoom}
						rotate={rotation}
						onLoadSuccess={handlePageLoadSuccess}
					/>
					{annotationsEnabled &&
						pageDims.width > 0 &&
						annotations.length > 0 && (
							<DocumentAnnotationOverlay
								annotations={annotations}
								containerWidth={pageDims.width}
								containerHeight={pageDims.height}
								rotation={rotation}
								onAnnotationClick={onAnnotationClick}
								onAnnotationHover={onAnnotationHover}
								renderAnnotationTooltip={renderAnnotationTooltip}
							/>
						)}
					{renderOverlay &&
						pageDims.width > 0 &&
						pageDims.height > 0 &&
						pageNaturalSize &&
						renderOverlay({
							width: pageDims.width,
							height: pageDims.height,
							originalWidth: pageNaturalSize.width,
							originalHeight: pageNaturalSize.height,
							pageNumber: currentPage,
							rotation,
						})}
				</div>
			</Document>
		</div>
	);
}
