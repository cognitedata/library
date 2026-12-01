// Component

export { getAllAnnotationColors, getAnnotationColor } from "./annotationColors";
export { CogniteFileViewer } from "./CogniteFileViewer";
export type { DocumentAnnotationOverlayProps } from "./DocumentAnnotationOverlay";
// Annotation overlay (for custom compositions)
export { DocumentAnnotationOverlay } from "./DocumentAnnotationOverlay";
// File resolution utilities
export {
	clearAllFileCache,
	clearFileCache,
	resolveFileDownloadConfig,
} from "./fileResolution";
// MIME type utilities
export {
	doesDocumentPreviewApiSupportFile,
	getComputedMimeType,
	getViewerType,
	inferMimeTypeFromUrl,
	isNativelySupportedMimeType,
} from "./mimeTypes";
// Types
export type {
	AnnotationResourceType,
	BoundingRect,
	CogniteFileViewerProps,
	DocumentAnnotation,
	FileSource,
	FileViewerType,
	OverlayRenderInfo,
	ResolvedFile,
	UseDocumentAnnotationsResult,
	UseFileResolverResult,
} from "./types";
export {
	clearAnnotationCache,
	useDocumentAnnotations,
} from "./useDocumentAnnotations";
// Hooks (for advanced / custom usage)
export { useFileResolver } from "./useFileResolver";
