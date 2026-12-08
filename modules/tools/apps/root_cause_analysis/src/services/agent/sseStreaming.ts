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

export const MAX_SSE_BYTES = 10 * 1024 * 1024;
export const MAX_SSE_EVENTS = 10_000;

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
	if (!line.startsWith("data: ")) return null;

	const dataStr = line.slice(6).trim();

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
// Main Streaming Handler
// ============================================================================

/**
 * Handles SSE streaming response from the Agent API
 *
 * Parses the stream, invokes callbacks for progress/chunks, and returns the final result.
 *
 * @param response - The fetch Response object with SSE stream
 * @param agentId - The agent ID for fallback in response
 * @param callbacks - Callbacks for progress and chunk events
 * @returns The final InternalAgentResponse
 * @throws Error if no result is received or stream fails
 */
export async function handleStreamingResponse(
	response: Response,
	agentId: string,
	callbacks: SSECallbacks = {}
): Promise<InternalAgentResponse> {
	const reader = response.body?.getReader();
	if (!reader) {
		throw new Error("Response body is not readable");
	}

	const decoder = new TextDecoder();
	let buffer = "";
	let finalResponse: InternalAgentResponse | null = null;
	let isDone = false;
	let totalBytes = 0;
	let eventCount = 0;

	try {
		while (!isDone) {
			const { done, value } = await reader.read();

			if (done) {
				isDone = true;
				// Flush remaining bytes from the decoder
				buffer += decoder.decode(new Uint8Array(), { stream: false });
			} else {
				totalBytes += value.byteLength;
				if (totalBytes > MAX_SSE_BYTES) {
					await reader.cancel();
					throw new SSEStreamLimitError("bytes", MAX_SSE_BYTES);
				}
				buffer += decoder.decode(value, { stream: true });
			}

			const lines = buffer.split("\n");
			// When the stream is done, process ALL lines (including the last);
			// otherwise keep the last partial line in the buffer.
			buffer = isDone ? "" : lines.pop() || "";

			for (const line of lines) {
				const trimmed = line.trim();
				if (!trimmed) continue;

				const parsed = parseSSEDataLine(trimmed);

				if (!parsed) continue;

				eventCount += 1;
				if (eventCount > MAX_SSE_EVENTS) {
					await reader.cancel();
					throw new SSEStreamLimitError("events", MAX_SSE_EVENTS);
				}

				if (
					typeof parsed === "object" &&
					parsed !== null &&
					"done" in parsed &&
					(parsed as { done: boolean }).done
				) {
					isDone = true;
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
		}
	} finally {
		reader.releaseLock();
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
