/**
 * API utilities for CDF operations
 *
 * Following patterns from:
 * - learning/endpoints/call-agent-api-with-sse.md
 * - learning/endpoints/handle-agent-action-loops.md
 */

import type { CogniteClient } from "@cognite/sdk";
import { getAppConfig } from "@/app-config/runtime";
import { cdfFetch, withCdfThrottle } from "@/utils/cdf-request";

// ============================================================================
// Constants
// ============================================================================

/**
 * CDF API version header value
 *
 * CRITICAL: Must use "alpha" for agent API, not other versions
 *
 * @example
 * ```typescript
 * import { CDF_API_VERSION } from '../../utils/api';
 * headers: {
 *   "cdf-version": CDF_API_VERSION, // "alpha"
 * }
 * ```
 */
export function getCdfApiVersion(): string {
	return getAppConfig().api.cdfApiVersion;
}

// ============================================================================
// Client Configuration
// ============================================================================

/**
 * Client configuration extracted from SDK
 */
export interface ClientConfig {
	baseUrl: string;
	headers: Record<string, string>;
	project: string;
}

/**
 * Extracts base URL, headers, and project from CogniteClient.
 *
 * @example
 * ```typescript
 * import { getClientConfig } from '../../utils/api';
 * const { baseUrl, headers, project } = getClientConfig(sdk);
 * ```
 */
export function getClientConfig(client: CogniteClient): ClientConfig {
	return {
		baseUrl: client.getBaseUrl(),
		headers: client.getDefaultRequestHeaders() as Record<string, string>,
		project: client.project,
	};
}

/**
 * Like getClientConfig but accepts null and returns null when client is missing.
 * Use this in call paths that may not have an authenticated client.
 */
export function getClientConfigOrNull(
	client: CogniteClient | null
): ClientConfig | null {
	if (!client) return null;
	return getClientConfig(client);
}

// ============================================================================
// API Endpoints
// ============================================================================

/**
 * Builds the agent chat API endpoint URL
 *
 * @example
 * ```typescript
 * const url = buildAgentChatUrl(sdk.project, baseUrl);
 * // => "https://api.cognitedata.com/api/v1/projects/my-project/ai/internal/agents/chat"
 * ```
 */
export function buildAgentChatUrl(project: string, baseUrl: string): string {
	return `${baseUrl}/api/v1/projects/${project}/ai/internal/agents/chat`;
}

/**
 * Builds the agents list API endpoint URL
 */
export function buildAgentsListUrl(project: string, baseUrl: string): string {
	return `${baseUrl}/api/v1/projects/${project}/ai/agents`;
}

// ============================================================================
// Request Building
// ============================================================================

/**
 * Creates standard headers for CDF API requests
 *
 * @example
 * ```typescript
 * const headers = createCDFHeaders(clientHeaders);
 * fetch(url, { headers });
 * ```
 */
export function createCDFHeaders(
	baseHeaders: Record<string, string>,
	contentType = "application/json"
): Record<string, string> {
	return {
		...baseHeaders,
		"Content-Type": contentType,
		"cdf-version": getCdfApiVersion(),
	};
}

// ============================================================================
// CDF Files helpers
// ============================================================================

function isMissingFileError(error: unknown): boolean {
	if (!error || typeof error !== "object") return false;
	const candidate = error as { status?: number; statusCode?: number };
	return (candidate.status ?? candidate.statusCode) === 404;
}

/**
 * Downloads the text content of a CDF file by externalId.
 * Returns null when the file does not exist yet (first-time use).
 * Throws on unexpected errors (non-404 HTTP failures).
 */
export async function downloadCdfFileText(
	client: CogniteClient,
	externalId: string
): Promise<string | null> {
	let files: Awaited<ReturnType<CogniteClient["files"]["retrieve"]>>;
	try {
		files = await withCdfThrottle(() =>
			client.files.retrieve([{ externalId }])
		);
	} catch (error) {
		if (isMissingFileError(error)) return null;
		throw error;
	}
	if (!files?.length) return null;
	const fileId = files[0].id;
	if (fileId == null) return null;
	const links = await withCdfThrottle(() =>
		client.files.getDownloadUrls([{ id: fileId }])
	);
	const downloadUrl = (links?.[0] as { downloadUrl?: string } | undefined)
		?.downloadUrl;
	if (!downloadUrl) return null;
	const response = await cdfFetch(downloadUrl);
	if (!response.ok)
		throw new Error(
			`Failed to download file "${externalId}" (HTTP ${response.status})`
		);
	return response.text();
}
