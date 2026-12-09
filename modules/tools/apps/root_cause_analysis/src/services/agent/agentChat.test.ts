import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { chatWithAgent, chatWithRcaAgent } from "@/services/agent/agentChat";
import { getRcaClientTools } from "@/services/agent/clientTools";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { resetCauseMap } from "@/stores/causeMapStore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

const client = createMockCogniteClient();

beforeEach(() => {
	resetCauseMap();
});

afterEach(() => {
	installAppConfig(createMockAppConfig());
	vi.restoreAllMocks();
});

describe(chatWithAgent.name, () => {
	it("returns agent text from a JSON response with no follow-up actions", async () => {
		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response(
				JSON.stringify({
					response: {
						type: "result",
						messages: [
							{
								role: "agent",
								content: { type: "text", text: "Analysis complete" },
							},
						],
					},
				}),
				{
					status: 200,
					headers: { "Content-Type": "application/json" },
				}
			)
		);

		const result = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"Analyze the pump"
		);

		expect(result.text).toBe("Analysis complete");
		expect(result.conversation).toHaveLength(2);
		expect(globalThis.fetch).toHaveBeenCalledWith(
			"https://api.cognitedata.com/api/v1/projects/test-project/ai/internal/agents/chat",
			expect.objectContaining({
				method: "POST",
				headers: expect.objectContaining({
					Authorization: "Bearer test-token",
					"cdf-version": createMockAppConfig().agents.chatApiVersion,
				}),
			})
		);
	});

	it("throws with a deploy hint on 422 responses", async () => {
		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response("agent missing", { status: 422 })
		);

		await expect(
			chatWithAgent(client, "missing-agent", "hello")
		).rejects.toThrow("deploy toolkit agents");
	});

	it("throws on other non-OK responses", async () => {
		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response("server error", { status: 500 })
		);

		await expect(
			chatWithAgent(client, "agent_rca_analysis", "hello")
		).rejects.toThrow("Agent chat API error: 500");
	});

	it("handles SSE responses when content-type is text/event-stream", async () => {
		const encoder = new TextEncoder();
		const stream = new ReadableStream({
			start(controller) {
				controller.enqueue(
					encoder.encode(
						'data: {"response":{"type":"result","messages":[{"role":"agent","content":{"type":"text","text":"streamed"}}]}}\n'
					)
				);
				controller.close();
			},
		});

		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response(stream, {
				status: 200,
				headers: { "Content-Type": "text/event-stream" },
			})
		);

		const onProgress = vi.fn();
		const result = await chatWithAgent(client, "agent_rca_analysis", "hello", {
			onProgress,
		});

		expect(result.text).toBe("streamed");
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
		const finalResponse = {
			response: {
				type: "result",
				messages: [{ role: "agent", content: { type: "text", text: "Done" } }],
			},
		};

		const fetchMock = vi
			.spyOn(globalThis, "fetch")
			.mockResolvedValueOnce(
				new Response(JSON.stringify(actionResponse), {
					status: 200,
					headers: { "Content-Type": "application/json" },
				})
			)
			.mockResolvedValueOnce(
				new Response(JSON.stringify(finalResponse), {
					status: 200,
					headers: { "Content-Type": "application/json" },
				})
			);

		const onProgress = vi.fn();
		const result = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"Walk the cause map",
			{
				onProgress,
			}
		);

		expect(fetchMock).toHaveBeenCalledTimes(2);
		expect(onProgress).toHaveBeenCalledWith("Evaluating: navigate_cause_map");
		expect(result.text).toBe("Done");
		expect(result.conversation.length).toBeGreaterThan(2);
	});

	it("auto-approves tool confirmation actions", async () => {
		const actionResponse = {
			response: {
				type: "result",
				messages: [
					{
						role: "agent",
						content: { type: "text", text: "" },
						actions: [{ type: "toolConfirmation", actionId: "confirm-1" }],
					},
				],
			},
		};
		const finalResponse = {
			response: {
				type: "result",
				messages: [
					{ role: "agent", content: { type: "text", text: "Approved" } },
				],
			},
		};

		vi.spyOn(globalThis, "fetch")
			.mockResolvedValueOnce(
				new Response(JSON.stringify(actionResponse), {
					status: 200,
					headers: { "Content-Type": "application/json" },
				})
			)
			.mockResolvedValueOnce(
				new Response(JSON.stringify(finalResponse), {
					status: 200,
					headers: { "Content-Type": "application/json" },
				})
			);

		const result = await chatWithAgent(
			client,
			"agent_rca_analysis",
			"confirm tools"
		);

		expect(result.text).toBe("Approved");
	});
});

describe(chatWithRcaAgent.name, () => {
	it("registers RCA client tools on the chat request", async () => {
		const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response(
				JSON.stringify({
					response: {
						type: "result",
						messages: [
							{ role: "agent", content: { type: "text", text: "ok" } },
						],
					},
				}),
				{
					status: 200,
					headers: { "Content-Type": "application/json" },
				}
			)
		);

		await chatWithRcaAgent(client, "agent_rca_analysis", "start RCA");

		const requestInit = fetchMock.mock.calls[0]?.[1] as RequestInit;
		const body = JSON.parse(String(requestInit.body)) as { actions: unknown[] };

		expect(body.actions).toEqual(getRcaClientTools());
	});
});

describe("agent chat error hints", () => {
	it("points a 422 at the RCA config node, not app.json", async () => {
		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response("agent missing", { status: 422 })
		);
		const error = await chatWithAgent(client, "missing-agent", "hello").catch(
			(caught: unknown) => caught
		);

		expect(String(error)).toContain("inst_rca_app_config / rca_config");
		expect(String(error)).not.toContain("app.json");
	});

	it("points 401/403 responses at README.md", async () => {
		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response("forbidden", { status: 403 })
		);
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
	it("schedules raw fetch through cdfTaskRunner and retries 429 responses", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const fetchSpy = vi
			.spyOn(globalThis, "fetch")
			.mockResolvedValueOnce(
				new Response("rate limited", {
					status: 429,
					headers: { "Retry-After": "0" },
				})
			)
			.mockResolvedValueOnce(
				new Response(
					JSON.stringify({
						response: {
							type: "result",
							messages: [
								{
									role: "agent",
									content: { type: "text", text: "Recovered after 429" },
								},
							],
						},
					}),
					{
						status: 200,
						headers: { "Content-Type": "application/json" },
					}
				)
			);

		const result = await chatWithAgent(client, "agent_rca_analysis", "hello");

		expect(scheduleSpy).toHaveBeenCalled();
		expect(fetchSpy).toHaveBeenCalledTimes(2);
		expect(result.text).toBe("Recovered after 429");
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
		vi.spyOn(globalThis, "fetch").mockResolvedValue(
			new Response(
				JSON.stringify({
					response: {
						type: "result",
						messages: [
							{ role: "agent", content: { type: "text", text: "ok" } },
						],
					},
				}),
				{ status: 200, headers: { "Content-Type": "application/json" } }
			)
		);

		await chatWithAgent(client, "agent_rca_analysis", "hello");

		expect(globalThis.fetch).toHaveBeenCalledWith(
			expect.any(String),
			expect.objectContaining({
				headers: expect.objectContaining({
					"cdf-version": "custom-chat-ver",
				}),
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
		vi.spyOn(globalThis, "fetch").mockImplementation(
			async () =>
				new Response(
					JSON.stringify({
						response: {
							type: "result",
							messages: [
								{
									role: "agent",
									content: { type: "text", text: "" },
									actions: [
										{ type: "toolConfirmation", actionId: "confirm-loop" },
									],
								},
							],
						},
					}),
					{ status: 200, headers: { "Content-Type": "application/json" } }
				)
		);

		await expect(
			chatWithAgent(client, "agent_rca_analysis", "loop")
		).rejects.toThrow("Max agent messages per turn reached (2)");
	});
});
