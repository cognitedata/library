/**
 * API utilities for CDF operations
 *
 * Following patterns from:
 * - learning/endpoints/call-agent-api-with-sse.md
 * - learning/endpoints/handle-agent-action-loops.md
 */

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
export const CDF_API_VERSION = 'alpha';

/**
 * Maximum messages per agent conversation turn
 */
export const MAX_MESSAGES_PER_TURN = 100;

/**
 * Cache TTL for agents list (5 minutes)
 */
export const AGENTS_CACHE_TTL_MS = 5 * 60 * 1000;

// ============================================================================
// API Endpoints
// ============================================================================

/**
 * Builds the chat completions API path (for use with authenticatedPost)
 */
export function buildChatCompletionsPath(project: string): string {
  return `/api/v1/projects/${project}/ai/openai/chat/completions`;
}

/**
 * @deprecated Use buildChatCompletionsPath with authenticatedPost instead
 */
export function buildChatCompletionsUrl(
  project: string,
  baseUrl: string,
): string {
  return `${baseUrl}${buildChatCompletionsPath(project)}`;
}
