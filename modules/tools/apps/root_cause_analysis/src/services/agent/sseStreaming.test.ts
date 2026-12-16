import { describe, expect, it, vi } from "vitest";

import {
	createActionReplyMessage,
	extractAllActions,
	type InternalAgentResponse,
	parseSSEText,
	SSEStreamLimitError,
} from "@/services/agent/sseStreaming";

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

describe(parseSSEText.name, () => {
	it("invokes progress and chunk callbacks and returns the final result", () => {
		const onProgress = vi.fn();
		const onChunk = vi.fn();
		const text = [
			'data: {"response":{"type":"progress","content":"Thinking"}}',
			'data: {"response":{"type":"responseChunk","content":"Hello"}}',
			'data: {"agentId":"agent-1","agentExternalId":"agent_rca_analysis","response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"Hello world"}}]}}',
			"data: [DONE]",
		].join("\n");

		const result = parseSSEText(text, "fallback-agent", {
			onProgress,
			onChunk,
		});

		expect(onProgress).toHaveBeenCalledWith("Thinking");
		expect(onChunk).toHaveBeenCalledWith("Hello");
		expect(result.agentExternalId).toBe("agent_rca_analysis");
		expect(result.response.messages[0]?.content.text).toBe("Hello world");
	});

	it("uses the fallback agent id when the stream omits agent metadata", () => {
		const text =
			'data: {"response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"ok"}}]}}\n';

		const result = parseSSEText(text, "fallback-agent");

		expect(result.agentId).toBe("fallback-agent");
		expect(result.agentExternalId).toBe("fallback-agent");
	});

	it("throws when no result event is received", () => {
		const text =
			'data: {"response":{"type":"progress","content":"only progress"}}\n';

		expect(() => parseSSEText(text, "agent-1")).toThrow(
			"No result response received from streaming API"
		);
	});

	it("ignores malformed SSE data lines", () => {
		const text = [
			"not-data: ignored",
			"data: {not-json",
			'data: {"response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"recovered"}}]}}',
		].join("\n");

		const result = parseSSEText(text, "agent-1");

		expect(result.response.messages[0]?.content.text).toBe("recovered");
	});

	it("throws a typed error when the stream exceeds the byte cap", () => {
		const text = `data: ${"a".repeat(11 * 1024 * 1024)}\n`;

		expect(() => parseSSEText(text, "agent-1")).toThrow(SSEStreamLimitError);
	});

	it("throws a typed error when the stream exceeds the event cap", () => {
		const eventLine =
			'data: {"response":{"type":"progress","content":"step"}}\n';

		expect(() => parseSSEText(eventLine.repeat(10_005), "agent-1")).toThrow(
			SSEStreamLimitError
		);
	});

	it("surfaces an SSE error event message instead of no-result error", () => {
		const text = 'data: {"response":{"type":"error","content":"boom"}}\n';

		expect(() => parseSSEText(text, "agent-1")).toThrow(/boom/);
	});

	it("accepts data: lines without a space after the colon", () => {
		const text = 'data:{"response":{"type":"result","messages":[]}}\n';

		const result = parseSSEText(text, "agent-1");

		expect(result.response.type).toBe("result");
	});
});
