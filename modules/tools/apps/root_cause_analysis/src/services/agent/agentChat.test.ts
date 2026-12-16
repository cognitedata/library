import { HttpError } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { chatWithAgent, chatWithRcaAgent } from "@/services/agent/agentChat";
import { getRcaClientTools } from "@/services/agent/clientTools";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { resetCauseMap } from "@/stores/causeMapStore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

const CHAT_PATH = "/api/v1/projects/test-project/ai/agents/chat";

beforeEach(() => {
	resetCauseMap();
});

afterEach(() => {
	installAppConfig(createMockAppConfig());
	vi.restoreAllMocks();
});

describe(chatWithAgent.name, () => {
	it("returns agent text from a JSON response with no follow-up actions", async () => {
		const post = vi
			.fn()
			.mockResolvedValue(jsonResult(agentText("Analysis complete")));
		const client = createMockCogniteClient({ post });

		const result = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"Analyze the pump"
		);

		expect(result.text).toBe("Analysis complete");
		expect(result.conversation).toHaveLength(2);
		expect(post).toHaveBeenCalledWith(
			CHAT_PATH,
			expect.objectContaining({
				responseType: "text",
				headers: {
					"cdf-version": createMockAppConfig().agents.chatApiVersion,
				},
				data: expect.objectContaining({
					agentExternalId: "agent_rca_analysis",
					stream: true,
				}),
			})
		);
	});

	it("throws with a deploy hint on 422 responses", async () => {
		const client = createMockCogniteClient({
			post: vi.fn().mockRejectedValue(httpError(422, "agent missing")),
		});

		await expect(
			chatWithAgent(client, "missing-agent", "hello")
		).rejects.toThrow("deploy toolkit agents");
	});

	it("throws on other non-OK responses", async () => {
		const client = createMockCogniteClient({
			post: vi.fn().mockRejectedValue(httpError(500, "server error")),
		});

		await expect(
			chatWithAgent(client, "agent_rca_analysis", "hello")
		).rejects.toThrow("Agent chat API error: 500");
	});

	it("parses SSE text when content-type is text/event-stream", async () => {
		const sse = [
			'data: {"response":{"type":"progress","content":"Thinking"}}',
			'data: {"response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"streamed"}}]}}',
			"data: [DONE]",
		].join("\n");
		const client = createMockCogniteClient({
			post: vi.fn().mockResolvedValue({
				data: sse,
				status: 200,
				headers: { "content-type": "text/event-stream" },
			}),
		});

		const onProgress = vi.fn();
		const result = await chatWithAgent(client, "agent_rca_analysis", "hello", {
			onProgress,
		});

		expect(result.text).toBe("streamed");
		expect(onProgress).toHaveBeenCalledWith("Thinking");
	});

	it("executes client tools and sends follow-up messages", async () => {
		const actionResponse = {
			response: {
				type: "result",
				cursor: "cursor-1",
				messages: [
					{
						role: "agent",
						content: { type: "text", text: "" },
						actions: [
							{
								type: "clientTool",
								id: "act-1",
								clientTool: {
									name: "navigate_cause_map",
									arguments: JSON.stringify({
										level_name: "Equipment Class",
										parent_path: [],
										evaluations: [
											{
												key: "cause_map_PU",
												label: "Pumps",
												relevant: true,
												reason: "Asset is a pump",
											},
										],
										selected_key: "cause_map_PU",
									}),
								},
							},
						],
					},
				],
			},
		};
		const post = vi
			.fn()
			.mockResolvedValueOnce(jsonResult(actionResponse))
			.mockResolvedValueOnce(jsonResult(agentText("Done")));
		const client = createMockCogniteClient({ post });

		const onProgress = vi.fn();
		const result = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"Walk the cause map",
			{ onProgress }
		);

		expect(post).toHaveBeenCalledTimes(2);
		const followupData = post.mock.calls[1]?.[1]?.data as {
			cursor: string;
			agentExternalId: string;
			messages: Array<{ actionId: string }>;
		};
		expect(followupData.cursor).toBe("cursor-1");
		expect(followupData.agentExternalId).toBe("agent_rca_analysis");
		expect(followupData.messages[0]?.actionId).toBe("act-1");
		expect(onProgress).toHaveBeenCalledWith("Evaluating: navigate_cause_map");
		expect(result.text).toBe("Done");
		expect(result.conversation.length).toBeGreaterThan(2);
	});

	it("auto-approves tool confirmation actions", async () => {
		const client = createMockCogniteClient({
			post: vi
				.fn()
				.mockResolvedValueOnce(jsonResult(confirmationResponse("confirm-1")))
				.mockResolvedValueOnce(jsonResult(agentText("Approved"))),
		});

		const result = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"confirm tools"
		);

		expect(result.text).toBe("Approved");
	});

	it("rejects without calling the API when the signal is already aborted", async () => {
		const post = vi.fn();
		const client = createMockCogniteClient({ post });
		const controller = new AbortController();
		controller.abort();

		await expect(
			chatWithAgent(client, "agent_rca_analysis", "hello", {
				signal: controller.signal,
			})
		).rejects.toThrow();
		expect(post).not.toHaveBeenCalled();
	});

	it("returns the agent's answer when the first message is empty and the second has text", async () => {
		const reply = jsonResult({
			response: {
				type: "result",
				messages: [
					{ role: "agent", content: { type: "text", text: "" } },
					{ role: "agent", content: { type: "text", text: "the answer" } },
				],
			},
		});
		const client = createMockCogniteClient({
			post: vi.fn().mockResolvedValue(reply),
		});

		const result = await chatWithAgent(client, "agent_rca_analysis", "hi");

		expect(result.text).toBe("the answer");
	});
});

describe(chatWithRcaAgent.name, () => {
	it("registers RCA client tools on the chat request", async () => {
		const post = vi.fn().mockResolvedValue(jsonResult(agentText("ok")));
		const client = createMockCogniteClient({ post });

		await chatWithRcaAgent(client, "agent_rca_analysis", "start RCA");

		const data = post.mock.calls[0]?.[1]?.data as { actions: unknown[] };
		expect(data.actions).toEqual(getRcaClientTools());
	});
});

describe("agent chat error hints", () => {
	it("points a 422 at the RCA config node, not app.json", async () => {
		const client = createMockCogniteClient({
			post: vi.fn().mockRejectedValue(httpError(422, "agent missing")),
		});
		const error = await chatWithAgent(client, "missing-agent", "hello").catch(
			(caught: unknown) => caught
		);

		expect(String(error)).toContain("inst_rca_app_config / rca_config");
		expect(String(error)).not.toContain("app.json");
	});

	it("points 401/403 responses at README.md", async () => {
		const client = createMockCogniteClient({
			post: vi.fn().mockRejectedValue(httpError(403, "forbidden")),
		});
		const error = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"hello"
		).catch((caught: unknown) => caught);

		expect(String(error)).toContain("agents:run");
		expect(String(error)).toContain("(see README.md).");
	});
});

describe("cdfTaskRunner routing", () => {
	it("schedules the SDK post through cdfTaskRunner", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const post = vi
			.fn()
			.mockResolvedValue(jsonResult(agentText("Scheduled response")));
		const client = createMockCogniteClient({ post });

		const result = await chatWithAgent(client, "agent_rca_analysis", "hello");

		expect(scheduleSpy).toHaveBeenCalled();
		expect(post).toHaveBeenCalledTimes(1);
		expect(result.text).toBe("Scheduled response");
	});
});

describe("config-driven agent chat settings", () => {
	it("sends cdf-version from config.agents.chatApiVersion", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				agents: { ...base.agents, chatApiVersion: "custom-chat-ver" },
			})
		);
		const post = vi.fn().mockResolvedValue(jsonResult(agentText("ok")));
		const client = createMockCogniteClient({ post });

		await chatWithAgent(client, "agent_rca_analysis", "hello");

		expect(post).toHaveBeenCalledWith(
			CHAT_PATH,
			expect.objectContaining({
				headers: { "cdf-version": "custom-chat-ver" },
			})
		);
	});

	it("enforces maxMessagesPerTurn from config.agents.maxMessagesPerTurn", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				agents: { ...base.agents, maxMessagesPerTurn: 2 },
			})
		);
		const client = createMockCogniteClient({
			post: vi
				.fn()
				.mockImplementation(async () =>
					jsonResult(confirmationResponse("confirm-loop"))
				),
		});

		await expect(
			chatWithAgent(client, "agent_rca_analysis", "loop")
		).rejects.toThrow("Max agent messages per turn reached (2)");
	});
});

function agentText(text: string) {
	return {
		response: {
			type: "result",
			messages: [{ role: "agent", content: { type: "text", text } }],
		},
	};
}

function confirmationResponse(actionId: string) {
	return {
		response: {
			type: "result",
			messages: [
				{
					role: "agent",
					content: { type: "text", text: "" },
					actions: [{ type: "toolConfirmation", actionId }],
				},
			],
		},
	};
}

function jsonResult(body: unknown) {
	return {
		data: JSON.stringify(body),
		status: 200,
		headers: { "content-type": "application/json" },
	};
}

function httpError(status: number, message: string): HttpError {
	return new HttpError(status, { error: { code: status, message } }, {});
}
