/**
 * API utilities for CDF operations
 */

import { aiPath } from "@/services/cdfHttp";

/**
 * Builds the chat completions API path (for use with authenticatedPost)
 */
export function buildChatCompletionsPath(project: string): string {
	return aiPath(project, "openai/chat/completions");
}
