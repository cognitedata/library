import type { CogniteClient, FileInfo } from "@cognite/sdk";
import type React from "react";

// ============================================================================
// File Source
// ============================================================================

export interface FileSource {
	space: string;
	externalId: string;
}

// ============================================================================
// Viewer Types
// ============================================================================

export type FileViewerType = "pdf" | "image" | "text" | "email" | "unsupported";

// ============================================================================
// Annotations
// ============================================================================

export type AnnotationResourceType =
	| "asset"
	| "file"
	| "timeSeries"
	| "sequence"
	| "event"
	| "diagram"
	| "unknown";

export interface DocumentAnnotation {
	id: string;
	/** Normalized bounding box (0-1 range relative to page) */
	x: number;
	y: number;
	width: number;
	height: number;
	/** 1-indexed page number */
	page: number;
	resourceType: AnnotationResourceType;
	linkedResource?: { space: string; externalId: string };
	/** Text content (e.g. tag name) */
	text?: string;
	annotationType: string;
}

// ============================================================================
// Resolved File
// ============================================================================

interface ResolvedFile {
	url?: string;
	pdfData?: Uint8Array;
	mimeType: string;
	fileInfo?: FileInfo;
	instanceId?: { space: string; externalId: string };
}

// ============================================================================
// Hook Results
// ============================================================================

export interface UseFileResolverResult extends Partial<ResolvedFile> {
	isLoading: boolean;
	error: Error | null;
}

export interface UseDocumentAnnotationsResult {
	annotations: DocumentAnnotation[];
	isLoading: boolean;
	error: Error | null;
}

// ============================================================================
// Component Props
// ============================================================================

export interface CogniteFileViewerProps {
	/** File source — CDF instance ID */
	source: FileSource;
	/** CogniteClient instance */
	client?: CogniteClient;

	// -- Annotations --
	/** Show diagram annotations overlay on PDFs (default: true) */
	showAnnotations?: boolean;

	// -- PDF controls --
	/** Current page (1-indexed). Uncontrolled if omitted. */
	page?: number;
	/** Called when the displayed page changes */
	onPageChange?: (page: number) => void;
	/** Called once the PDF document is loaded */
	onDocumentLoad?: (info: { numPages: number }) => void;

	// -- Zoom --
	/** Current zoom level (1 = 100%). Supports controlled + uncontrolled. */
	zoom?: number;
	/** Called when zoom changes (Ctrl/Cmd+wheel or pinch) */
	onZoomChange?: (zoom: number) => void;
	/** Minimum zoom level (default: 0.25) */
	minZoom?: number;
	/** Maximum zoom level (default: 5) */
	maxZoom?: number;

	// -- Fit --
	/** Auto-fit mode: 'width' fits page to container width */
	fitMode?: "width";

	// -- Customisation --
	/** Render the loading indicator */
	renderLoading: () => React.ReactNode;
	/** Render the error view */
	renderError: (error: Error) => React.ReactNode;
	/** Render the "unsupported file" view */
	renderUnsupported: (mimeType: string | undefined) => React.ReactNode;

	className?: string;
	style?: React.CSSProperties;
}
