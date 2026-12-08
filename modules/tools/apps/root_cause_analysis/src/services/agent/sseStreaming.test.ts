import { afterEach, describe, expect, it, vi } from "vitest";

import {
	createActionReplyMessage,
	extractAllActions,
	handleStreamingResponse,
	type InternalAgentResponse,
	SSEStreamLimitError,
} from "@/services/agent/sseStreaming";

afterEach(() => {
	vi.restoreAllMocks();
});

function createStreamResponse(
	chunks: string[],
	contentType = "text/event-stream"
): Response {
	const encoder = new TextEncoder();
	const stream = new ReadableStream({
		start(controller) {
			for (const chunk of chunks) {
				controller.enqueue(encoder.encode(chunk));
			}
			controller.close();
		},
	});
	return new Response(stream, {
		status: 200,
		headers: { "Content-Type": contentType },
	});
}

describe(extractAllActions.name, () => {
	it("collects actions from all agent messages", () => {
		const raw: InternalAgentResponse = {
			agentId: "agent-1",
			agentExternalId: "agent_rca_analysis",
			response: {
				type: "result",
				messages: [
					{
						role: "agent",
						content: { type: "text", text: "hi" },
						actions: [{ type: "clientTool", id: "a1" }],
					},
					{
						role: "agent",
						content: { type: "text", text: "bye" },
						actions: [{ type: "toolConfirmation", actionId: "a2" }],
					},
				],
			},
		};

		expect(extractAllActions(raw)).toEqual([
			{ type: "clientTool", id: "a1" },
			{ type: "toolConfirmation", actionId: "a2" },
		]);
	});

	it("returns an empty array when no actions are present", () => {
		const raw: InternalAgentResponse = {
			agentId: "agent-1",
			agentExternalId: "agent_rca_analysis",
			response: {
				type: "result",
				messages: [{ role: "agent", content: { type: "text", text: "done" } }],
			},
		};

		expect(extractAllActions(raw)).toEqual([]);
	});
});

describe(createActionReplyMessage.name, () => {
	it("builds a clientTool reply message", () => {
		expect(
			createActionReplyMessage("clientTool", "act-1", "tool output")
		).toEqual({
			role: "action",
			type: "clientTool",
			actionId: "act-1",
			content: { type: "text", text: "tool output" },
			data: [],
		});
	});

	it("builds a toolConfirmation reply message", () => {
		expect(createActionReplyMessage("toolConfirmation", "act-2")).toEqual({
			role: "action",
			type: "toolConfirmation",
			actionId: "act-2",
			status: "ALLOW",
		});
	});

	it("returns an empty object for unknown action types", () => {
		expect(createActionReplyMessage("unknown", "act-3")).toEqual({});
	});
});

describe(handleStreamingResponse.name, () => {
	it("invokes progress and chunk callbacks and returns the final result", async () => {
		const onProgress = vi.fn();
		const onChunk = vi.fn();
		const response = createStreamResponse([
			'data: {"response":{"type":"progress","content":"Thinking"}}\n',
			'data: {"response":{"type":"responseChunk","content":"Hello"}}\n',
			'data: {"agentId":"agent-1","agentExternalId":"agent_rca_analysis","response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"Hello world"}}]}}\n',
			"data: [DONE]\n",
		]);

		const result = await handleStreamingResponse(response, "fallback-agent", {
			onProgress,
			onChunk,
		});

		expect(onProgress).toHaveBeenCalledWith("Thinking");
		expect(onChunk).toHaveBeenCalledWith("Hello");
		expect(result.agentExternalId).toBe("agent_rca_analysis");
		expect(result.response.messages[0]?.content.text).toBe("Hello world");
	});

	it("uses the fallback agent id when the stream omits agent metadata", async () => {
		const response = createStreamResponse([
			'data: {"response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"ok"}}]}}\n',
		]);

		const result = await handleStreamingResponse(response, "fallback-agent");

		expect(result.agentId).toBe("fallback-agent");
		expect(result.agentExternalId).toBe("fallback-agent");
	});

	it("throws when the response body is not readable", async () => {
		const response = new Response(null, { status: 200 });

		await expect(handleStreamingResponse(response, "agent-1")).rejects.toThrow(
			"Response body is not readable"
		);
	});

	it("throws when no result event is received", async () => {
		const response = createStreamResponse([
			'data: {"response":{"type":"progress","content":"only progress"}}\n',
		]);

		await expect(handleStreamingResponse(response, "agent-1")).rejects.toThrow(
			"No result response received from streaming API"
		);
	});

	it("ignores malformed SSE data lines", async () => {
		const response = createStreamResponse([
			"not-data: ignored\n",
			"data: {not-json\n",
			'data: {"response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"recovered"}}]}}\n',
		]);

		const result = await handleStreamingResponse(response, "agent-1");

		expect(result.response.messages[0]?.content.text).toBe("recovered");
	});

	it("throws a typed error when the stream exceeds the byte cap", async () => {
		const chunk = "a".repeat(1024 * 1024);
		const chunks = Array.from({ length: 12 }, () => `data: ${chunk}\n`);
		const response = createStreamResponse(chunks);

		await expect(handleStreamingResponse(response, "agent-1")).rejects.toThrow(
			SSEStreamLimitError
		);
	});

	it("throws a typed error when the stream exceeds the event cap", async () => {
		const eventLine =
			'data: {"response":{"type":"progress","content":"step"}}\n';
		const chunks = [eventLine.repeat(10_005)];
		const response = createStreamResponse(chunks);

		await expect(handleStreamingResponse(response, "agent-1")).rejects.toThrow(
			SSEStreamLimitError
		);
	});
});
