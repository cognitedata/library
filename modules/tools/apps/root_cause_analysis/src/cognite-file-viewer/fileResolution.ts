import type { CogniteClient, FileInfo } from "@cognite/sdk";
import { authenticatedPost } from "@/services/cdfHttp";
import {
	DocumentMimeType,
	doesDocumentPreviewApiSupportFile,
	getComputedMimeType,
	isNativelySupportedMimeType,
	isOutlookMsgFile,
	OutlookMessageMimeType,
} from "./mimeTypes";

// ============================================================================
// Download URL helpers
// ============================================================================

/**
 * Get download URL with extended expiration (59 min instead of default ~30 min).
 * The JS SDK doesn't expose `extendedExpiration`, so we call the API directly.
 */
async function getDownloadUrlExtended(
	client: CogniteClient,
	fileId: number
): Promise<string> {
	const result = await authenticatedPost<{
		items: Array<{ downloadUrl: string }>;
	}>(client, `/api/v1/projects/${client.project}/files/downloadlink`, {
		data: { items: [{ id: fileId }] },
		params: { extendedExpiration: true },
	});
	const downloadUrl = result.data.items[0]?.downloadUrl;
	if (!downloadUrl) throw new Error(`No download URL for file ${fileId}`);
	return downloadUrl;
}

/**
 * Fetch converted PDF bytes via the authenticated Document Preview API.
 *
 * Returns in-memory bytes so PDF.js can load without fetch(blob:...) — required
 * under Flows CSP where connect-src does not allow blob: URLs.
 */
async function getPdfPreviewData(
	client: CogniteClient,
	fileId: number
): Promise<Uint8Array> {
	const pdfBytes = await client.documents.preview.documentAsPdf(fileId);
	return pdfBytes instanceof Uint8Array ? pdfBytes : new Uint8Array(pdfBytes);
}

// ============================================================================
// Main resolution function
// ============================================================================

export interface ResolvedFileConfig {
	url?: string;
	pdfData?: Uint8Array;
	mimeType: string;
}

/**
 * Resolve a CDF file to a download URL and effective MIME type.
 *
 * Strategy:
 * 1. Natively supported (images, PDF, text) → direct download with extended expiry
 * 2. Office documents → PDF conversion via Document Preview API (authenticated bytes)
 * 3. Otherwise → throws
 *
 * TIFF images use the same downloadlink path as Fusion; CogniteFileViewer decodes
 * them client-side because browsers cannot render TIFF in an img element.
 */
export async function resolveFileDownloadConfig(
	client: CogniteClient,
	file: FileInfo
): Promise<ResolvedFileConfig> {
	const computedMimeType = getComputedMimeType(file);

	if (computedMimeType && isNativelySupportedMimeType(computedMimeType)) {
		const url = await getDownloadUrlExtended(client, file.id);
		return { url, mimeType: computedMimeType };
	}
	if (isOutlookMsgFile(file)) {
		const url = await getDownloadUrlExtended(client, file.id);
		return { url, mimeType: OutlookMessageMimeType.MSG };
	}
	if (doesDocumentPreviewApiSupportFile(file)) {
		const pdfData = await getPdfPreviewData(client, file.id);
		return { pdfData, mimeType: DocumentMimeType.PDF };
	}
	throw new Error(
		`Unsupported file type (id: ${file.id}, name: ${file.name}, mimeType: ${file.mimeType})`
	);
}
