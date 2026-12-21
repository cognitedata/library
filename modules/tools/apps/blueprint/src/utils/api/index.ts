/**
 * API utilities for CDF operations
 *
 * Following patterns from:
 * - learning/endpoints/call-agent-api-with-sse.md
 * - learning/endpoints/handle-agent-action-loops.md
 */

import { getAppConfig } from "@/app-config";
import type { CogniteClient } from "@cognite/sdk";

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
export const CDF_API_VERSION = "alpha";

/**
 * Default base URL for CDF API from the config node.
 */
export function getDefaultCdfBaseUrl(): string {
  return getAppConfig().fusion.defaultBaseUrl;
}

/**
 * Maximum messages per agent conversation turn
 */
export const MAX_MESSAGES_PER_TURN = 100;

// ============================================================================
// Client Configuration
// ============================================================================

/**
 * Extended CogniteClient interface with helper methods
 */
interface CogniteClientWithHelpers {
  getBaseUrl?: () => string;
  getDefaultRequestHeaders?: () => Record<string, string>;
}

/**
 * Client configuration extracted from SDK
 */
export interface ClientConfig {
  baseUrl: string;
  headers: Record<string, string>;
}

/**
 * Extracts base URL and headers from CogniteClient
 *
 * CRITICAL GOTCHA: Always use this instead of hardcoding URLs
 *
 * @example
 * ```typescript
 * import { getClientConfig } from '../../utils/api';
 * const { baseUrl, headers } = getClientConfig(sdk);
 * ```
 */
export function getClientConfig(client: CogniteClient): ClientConfig {
  const clientWithHelpers = client as CogniteClient & CogniteClientWithHelpers;
  return {
    baseUrl: clientWithHelpers.getBaseUrl?.() ?? getDefaultCdfBaseUrl(),
    headers: clientWithHelpers.getDefaultRequestHeaders?.() ?? {},
  };
}

// ============================================================================
// API Endpoints
// ============================================================================

/**
 * Builds the agent chat API endpoint URL
 *
 * @example
 * ```typescript
 * const url = buildAgentChatUrl({ project: sdk.project, baseUrl });
 * // => "https://api.cognitedata.com/api/v1/projects/my-project/ai/internal/agents/chat"
 * ```
 */
export function buildAgentChatUrl({
  project,
  baseUrl,
}: {
  project: string;
  baseUrl: string;
}): string {
  return `${baseUrl}/api/v1/projects/${project}/ai/internal/agents/chat`;
}
