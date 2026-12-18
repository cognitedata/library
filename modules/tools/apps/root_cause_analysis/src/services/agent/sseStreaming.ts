/**
 * SSE Streaming - Server-Sent Events parsing and handling
 *
 * Provides utilities for parsing SSE streams from the Cognite Agent API.
 * Handles progress updates, response chunks, and final results.
 *
 * Extracted from cdfHelper.ts for better maintainability.
 *
 * @module sseStreaming
 */

// ============================================================================
// Types
// ============================================================================

export interface InternalAgentResponse {
	agentId: string;
	agentExternalId: string;
	response: {
		type: "result";
		cursor?: string;
		messages: Array<{
			content: { type: "text"; text: string };
			role: "agent" | "user" | "action";
			data?: Array<Record<string, unknown>>;
			actions?: Array<{
				type: string;
				id?: string;
				actionId?: string;
				clientTool?: {
					name: string;
					arguments: string | Record<string, unknown>;
				};
				[key: string]: unknown;
			}>;
		}>;
	};
}

interface SSECallbacks {
	onProgress?: (progress: string) => void;
	onChunk?: (chunk: string) => void;
}

const MAX_SSE_BYTES = 10 * 1024 * 1024;
const MAX_SSE_EVENTS = 10_000;

export class SSEStreamLimitError extends Error {
	readonly limitType: "bytes" | "events";
	readonly limit: number;

	constructor(limitType: "bytes" | "events", limit: number) {
		super(
			limitType === "bytes"
				? `SSE stream exceeded maximum byte limit (${limit} bytes)`
				: `SSE stream exceeded maximum event limit (${limit} events)`
		);
		this.name = "SSEStreamLimitError";
		this.limitType = limitType;
		this.limit = limit;
	}
}

// ============================================================================
// SSE Parsing
// ============================================================================

/**
 * Parses a single SSE data line and returns the parsed JSON or null
 */
function parseSSEDataLine(line: string): unknown | null {
	if (!line.startsWith("data:")) return null;

	const dataStr = line.slice(5).trim();

	if (dataStr === "[DONE]") return { done: true };

	try {
		return JSON.parse(dataStr);
	} catch {
		return null;
	}
}

/**
 * Processes SSE data and invokes appropriate callbacks
 *
 * @returns The final response if this is a result event, null otherwise
 */
function processSSEData(
	data: Record<string, unknown>,
	agentId: string,
	callbacks: SSECallbacks
): InternalAgentResponse | null {
	const sseResponse = data.response as Record<string, unknown> | undefined;

	if (!sseResponse) return null;

	const type = sseResponse.type as string | undefined;

	switch (type) {
		case "progress":
			if (sseResponse.content) {
				callbacks.onProgress?.(String(sseResponse.content));
			}
			break;

		case "responseChunk":
			if (sseResponse.content) {
				callbacks.onChunk?.(String(sseResponse.content));
			}
			break;

		case "error": {
			const message =
				typeof sseResponse.content === "string" && sseResponse.content.trim()
					? sseResponse.content.trim()
					: "Agent streaming API returned an error event";
			throw new Error(message);
		}

		case "result":
			return {
				agentId: (data.agentId as string) || agentId,
				agentExternalId: (data.agentExternalId as string) || agentId,
				response: {
					type: "result",
					cursor: sseResponse.cursor as string | undefined,
					messages: (sseResponse.messages ||
						[]) as InternalAgentResponse["response"]["messages"],
				},
			};
	}

	return null;
}

// ============================================================================
// Buffered SSE Parser
// ============================================================================

/**
 * Parses a fully buffered SSE body from the Agent API.
 *
 * The SDK HTTP client buffers the whole response, so progress/chunk callbacks fire
 * after the turn completes rather than live.
 *
 * @param text - The buffered SSE response body
 * @param agentId - The agent ID for fallback in response
 * @param callbacks - Callbacks for progress and chunk events
 * @returns The final InternalAgentResponse
 * @throws SSEStreamLimitError when byte/event caps are exceeded; Error if no result is present
 */
export function parseSSEText(
	text: string,
	agentId: string,
	callbacks: SSECallbacks = {}
): InternalAgentResponse {
	if (new TextEncoder().encode(text).byteLength > MAX_SSE_BYTES) {
		throw new SSEStreamLimitError("bytes", MAX_SSE_BYTES);
	}

	let finalResponse: InternalAgentResponse | null = null;
	let eventCount = 0;

	for (const line of text.split("\n")) {
		const trimmed = line.trim();
		if (!trimmed) continue;

		const parsed = parseSSEDataLine(trimmed);
		if (!parsed) continue;

		eventCount += 1;
		if (eventCount > MAX_SSE_EVENTS) {
			throw new SSEStreamLimitError("events", MAX_SSE_EVENTS);
		}

		if (
			typeof parsed === "object" &&
			"done" in parsed &&
			(parsed as { done: boolean }).done
		) {
			break;
		}

		const result = processSSEData(
			parsed as Record<string, unknown>,
			agentId,
			callbacks
		);
		if (result) {
			finalResponse = result;
		}
	}

	if (!finalResponse) {
		throw new Error("No result response received from streaming API");
	}

	return finalResponse;
}

// ============================================================================
// Action Extraction
// ============================================================================

/**
 * Extracts all actions from an internal chat response
 */
export function extractAllActions(
	rawResponse: InternalAgentResponse
): Array<Record<string, unknown>> {
	const actions: Array<Record<string, unknown>> = [];

	try {
		const messages = rawResponse.response?.messages || [];
		for (const msg of messages) {
			for (const act of msg.actions || []) {
				actions.push(act as Record<string, unknown>);
			}
		}
	} catch {
		// Action extraction failed - not critical
	}

	return actions;
}

/**
 * Creates an action reply message for the API
 */
export function createActionReplyMessage(
	actionType: string,
	actionId: string,
	text?: string
): Record<string, unknown> {
	if (actionType === "clientTool") {
		return {
			role: "action",
			type: "clientTool",
			actionId,
			content: { type: "text", text: text || "" },
			data: [],
		};
	}

	if (actionType === "toolConfirmation") {
		return {
			role: "action",
			type: "toolConfirmation",
			actionId,
			status: "ALLOW",
		};
	}

	return {};
}
