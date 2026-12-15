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

/**
 * Gets the agent API base URL from the SDK
 *
 * @example
 * ```typescript
 * import { getAgentAPIBaseUrl } from '../../utils/api';
 * const baseUrl = getAgentAPIBaseUrl(sdk);
 * ```
 */
export function getAgentAPIBaseUrl(sdk: CogniteClient): string {
  const { baseUrl } = getClientConfig(sdk);
  return baseUrl;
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
    "cdf-version": CDF_API_VERSION,
  };
}

/**
 * Creates headers with authorization token
 */
export function createAuthorizedHeaders(
  token: string,
  baseHeaders: Record<string, string> = {}
): Record<string, string> {
  return {
    ...baseHeaders,
    "Content-Type": "application/json",
    Authorization: `Bearer ${token}`,
    "cdf-version": CDF_API_VERSION,
  };
}

// ============================================================================
// SSE Parsing
// ============================================================================

/**
 * Parsed SSE event from agent response
 */
export interface SSEEvent {
  type: "progress" | "responseChunk" | "result" | "error" | "done";
  content?: string;
  data?: unknown;
  cursor?: string;
  messages?: unknown[];
}

/**
 * Parses an SSE data line into a structured event
 *
 * CRITICAL GOTCHA: SSE streams can split JSON across chunks,
 * requiring buffer management. Use parseSSEStream instead for full parsing.
 *
 * @example
 * ```typescript
 * const event = parseSSELine('data: {"response":{"type":"progress","content":"Thinking..."}}');
 * if (event?.type === 'progress') {
 *   onProgress(event.content);
 * }
 * ```
 */
export function parseSSELine(line: string): SSEEvent | null {
  if (!line.startsWith("data: ")) return null;

  const dataStr = line.slice(6).trim();

  if (dataStr === "[DONE]") {
    return { type: "done" };
  }

  try {
    const data = JSON.parse(dataStr);
    const response = data.response;

    if (!response) return null;

    return {
      type: response.type,
      content: response.content,
      data: data,
      cursor: response.cursor,
      messages: response.messages,
    };
  } catch {
    return null;
  }
}

/**
 * Parses an SSE stream from a Response object
 *
 * CRITICAL GOTCHA: Buffer incomplete lines between chunks
 *
 * @example
 * ```typescript
 * const result = await parseSSEStream(response, {
 *   onProgress: (text) => setProgress(text),
 *   onChunk: (chunk) => appendResponse(chunk),
 * });
 * console.log(result.finalResponse);
 * ```
 */
export async function parseSSEStream<T>(
  response: Response,
  callbacks?: {
    onProgress?: (content: string) => void;
    onChunk?: (content: string) => void;
    onEvent?: (event: SSEEvent) => void;
  }
): Promise<{ finalResponse: T | null; events: SSEEvent[] }> {
  const reader = response.body?.getReader();
  if (!reader) {
    throw new Error("Response body is not readable");
  }

  const decoder = new TextDecoder();
  let buffer = "";
  let finalResponse: T | null = null;
  const events: SSEEvent[] = [];
  let isReading = true;

  try {
    while (isReading) {
      const { done, value } = await reader.read();
      if (done) {
        isReading = false;
        continue;
      }

      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split("\n");
      buffer = lines.pop() || ""; // Keep incomplete line in buffer

      for (const line of lines) {
        const event = parseSSELine(line);
        if (!event) continue;

        events.push(event);
        callbacks?.onEvent?.(event);

        if (event.type === "progress" && event.content) {
          callbacks?.onProgress?.(event.content);
        } else if (event.type === "responseChunk" && event.content) {
          callbacks?.onChunk?.(event.content);
        } else if (event.type === "result") {
          finalResponse = event.data as T;
        } else if (event.type === "done") {
          isReading = false;
          break;
        }
      }
    }
  } finally {
    reader.releaseLock();
  }

  return { finalResponse, events };
}

// ============================================================================
// Error Handling
// ============================================================================

/**
 * API error with additional context
 */
export class CDFAPIError extends Error {
  constructor(
    message: string,
    public readonly status: number,
    public readonly statusText: string,
    public readonly body?: unknown
  ) {
    super(message);
    this.name = "CDFAPIError";
  }
}

/**
 * Handles API response errors consistently
 *
 * @example
 * ```typescript
 * const response = await fetch(url, options);
 * await handleAPIResponse(response);
 * return response.json();
 * ```
 */
export async function handleAPIResponse(response: Response): Promise<void> {
  if (!response.ok) {
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      body = await response.text().catch(() => null);
    }

    throw new CDFAPIError(
      `API request failed: ${response.status} ${response.statusText}`,
      response.status,
      response.statusText,
      body
    );
  }
}
