import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { getAppConfig } from "../app-config/runtime";
import {
	agentChat,
	ensureDefaultAgent,
	getAgentDetails,
	getDefaultAgentExternalId,
	getDefaultAgentInstructions,
	getSupportedModelNames,
	getSupportedRuntimeVersions,
	listAgents,
	updateAgent,
	upsertAgent,
} from "../services/agentsService";
import { mockClient as mockCogniteClient } from "../testing/mockFactories";

const mockClient = mockCogniteClient({
	project: "test-project",
	getBaseUrl: () => "https://api.cognitedata.com",
	getDefaultRequestHeaders: () => ({
		Authorization: "Bearer test-token",
		"x-cdp-project": "test-project",
	}),
});

describe("getDefaultAgentExternalId", () => {
	it("builds agent id from project", () => {
		expect(getDefaultAgentExternalId(mockClient)).toBe(
			"test-project_work_order_classifier_helper_agent"
		);
	});

	it("returns default project id when client is null", () => {
		expect(getDefaultAgentExternalId(null)).toBe(
			"default_work_order_classifier_helper_agent"
		);
	});
});

describe("getDefaultAgentInstructions", () => {
	it("returns a non-empty instructions string", () => {
		const instructions = getDefaultAgentInstructions();
		expect(typeof instructions).toBe("string");
		expect(instructions.length).toBeGreaterThan(0);
		expect(instructions).toContain("failure_mode_external_id");
	});
});

describe("listAgents", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns agents on success", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [
					{ externalId: "agent-1", name: "Agent One", model: "gpt-4" },
					{ externalId: "agent-2", name: "Agent Two" },
				],
			}),
		} as Response);

		const result = await listAgents(mockClient);
		expect(result).toHaveLength(2);
		expect(result[0].externalId).toBe("agent-1");
		expect(result[0].model).toBe("gpt-4");
	});

	it("rejects when the agents list response is not ok", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 503,
			text: async () => "unavailable",
		} as Response);
		await expect(listAgents(mockClient)).rejects.toThrow("503");
	});

	it("returns empty array when client is null", async () => {
		expect(await listAgents(null)).toEqual([]);
	});

	it("rejects when the agents list request fails", async () => {
		const network = new Error("Network");
		vi.mocked(fetch).mockRejectedValueOnce(network);
		await expect(listAgents(mockClient)).rejects.toBe(network);
	});
});

describe("getSupportedModelNames", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns sorted model names on success", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				languageModels: [{ name: "gpt-4o" }, { name: "azure/gpt-4.1-mini" }],
			}),
		} as Response);

		const result = await getSupportedModelNames(mockClient);
		expect(result).toEqual(["azure/gpt-4.1-mini", "gpt-4o"]);
	});

	it("returns empty array when client is null", async () => {
		expect(await getSupportedModelNames(null)).toEqual([]);
	});

	it("rejects when the model availability response is not ok", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 500,
			text: async () => "server error",
		} as Response);
		await expect(getSupportedModelNames(mockClient)).rejects.toThrow("500");
	});

	it("returns an empty string for a model entry with no name", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({ languageModels: [{}, { name: "gpt-4o" }] }),
		} as Response);
		expect(await getSupportedModelNames(mockClient)).toEqual(["", "gpt-4o"]);
	});

	it("returns an empty array when languageModels is missing", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({}),
		} as Response);
		expect(await getSupportedModelNames(mockClient)).toEqual([]);
	});

	it("rejects when the model availability request fails", async () => {
		const network = new Error("Network");
		vi.mocked(fetch).mockRejectedValueOnce(network);
		await expect(getSupportedModelNames(mockClient)).rejects.toBe(network);
	});
});

describe("getSupportedRuntimeVersions", () => {
	const fallback = () => getAppConfig().agent.fallbackRuntimeVersions;

	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns the configured fallback when the client is null", async () => {
		expect(await getSupportedRuntimeVersions(null)).toEqual(fallback());
		expect(fetch).not.toHaveBeenCalled();
	});

	it("returns the configured fallback on a non-ok response", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({ ok: false } as Response);
		expect(await getSupportedRuntimeVersions(mockClient)).toEqual(fallback());
	});

	it("returns the configured fallback when the agents runtime list is empty", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [{ path: "/ai/agents", agentRuntimeVersions: [] }],
			}),
		} as Response);
		expect(await getSupportedRuntimeVersions(mockClient)).toEqual(fallback());
	});

	it("returns the configured fallback when no agents availability item is present", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({ items: [{ path: "/ai/chat" }] }),
		} as Response);
		expect(await getSupportedRuntimeVersions(mockClient)).toEqual(fallback());
	});

	it("maps preview and hidden flags and defaults the rest", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [
					{ path: "/other" },
					{
						path: "/ai/agents",
						agentRuntimeVersions: [
							{
								version: "1.2.0",
								releaseStage: "stable",
								visibility: "public",
							},
							{
								version: "2.0.0-beta",
								releaseStage: "preview",
								visibility: "hidden",
							},
							{ releaseStage: "deprecated", visibility: "internal" },
						],
					},
				],
			}),
		} as Response);

		expect(await getSupportedRuntimeVersions(mockClient)).toEqual([
			{ version: "1.2.0", releaseStage: "stable", visibility: "public" },
			{ version: "2.0.0-beta", releaseStage: "preview", visibility: "hidden" },
			{ version: "", releaseStage: "stable", visibility: "public" },
		]);
	});

	it("returns the configured fallback when the availability request throws", async () => {
		vi.mocked(fetch).mockRejectedValueOnce(new Error("Network"));
		expect(await getSupportedRuntimeVersions(mockClient)).toEqual(fallback());
	});
});

describe("upsertAgent", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns externalId on success", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({}),
		} as Response);

		const result = await upsertAgent(mockClient, {
			externalId: "new-agent",
			name: "New Agent",
			model: "gpt-4o",
		});
		expect(result).toBe("new-agent");
	});

	it("throws on non-ok response", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 400,
			text: async () => "Bad request",
		} as Response);

		await expect(
			upsertAgent(mockClient, { externalId: "x", name: "X", model: "m" })
		).rejects.toThrow("400");
	});

	it("throws when client is null", async () => {
		await expect(
			upsertAgent(null, { externalId: "x", name: "X", model: "m" })
		).rejects.toThrow("not available");
	});
});

describe("ensureDefaultAgent", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns existing agent externalId without creating", async () => {
		const agentId = "test-project_work_order_classifier_helper_agent";
		// getAgentDetails → POST /byids returns the agent
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [{ externalId: agentId, name: "Work Order Classifier Helper" }],
			}),
		} as Response);

		const result = await ensureDefaultAgent(mockClient);
		expect(result).toEqual({ externalId: agentId });
		expect(fetch).toHaveBeenCalledTimes(1);
	});

	it("throws when the toolkit agent is missing", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({ items: [] }),
		} as Response);

		await expect(ensureDefaultAgent(mockClient)).rejects.toThrow(
			/was not found/
		);
		expect(fetch).toHaveBeenCalledTimes(1);
	});

	it("propagates a network error instead of reporting the agent as missing", async () => {
		const network = new Error("Network");
		vi.mocked(fetch).mockRejectedValueOnce(network);
		await expect(ensureDefaultAgent(mockClient)).rejects.toBe(network);
	});
});

describe("updateAgent", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns false when the agent lookup succeeds with no item", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({ items: [] }),
		} as Response);
		const result = await updateAgent(mockClient, "missing-agent", {
			instructions: "new",
		});
		expect(result).toBe(false);
	});

	it("throws when the agent lookup response is not ok", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 500,
			text: async () => "server error",
		} as Response);
		await expect(
			updateAgent(mockClient, "missing-agent", { instructions: "new" })
		).rejects.toThrow("500");
	});

	it("updates agent and returns true on success", async () => {
		// getAgentDetails → POST /byids
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [{ externalId: "my-agent", name: "My Agent", model: "gpt-4o" }],
			}),
		} as Response);
		// upsertAgent
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({}),
		} as Response);

		const result = await updateAgent(mockClient, "my-agent", {
			instructions: "Updated!",
		});
		expect(result).toBe(true);

		const upsertCall = vi.mocked(fetch).mock.calls[1];
		const body = JSON.parse(upsertCall[1]?.body as string);
		expect(body.items[0].instructions).toBe("Updated!");
	});

	it("preserves the existing agent tools when params.tools is omitted", async () => {
		const tools = [{ type: "queryKnowledgeGraph", name: "kg" }];
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [{ externalId: "my-agent", name: "My Agent", tools }],
			}),
		} as Response);
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({}),
		} as Response);

		await updateAgent(mockClient, "my-agent", { model: "azure/gpt-4o" });

		const body = JSON.parse(vi.mocked(fetch).mock.calls[1][1]?.body as string);
		expect(body.items[0].tools).toEqual(tools);
	});
});

describe("getAgentDetails", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns the agent tools so callers can preserve them", async () => {
		const tools = [{ type: "queryKnowledgeGraph", name: "kg" }];
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [{ externalId: "my-agent", name: "My Agent", tools }],
			}),
		} as Response);

		const result = await getAgentDetails(mockClient, "my-agent");
		expect(result?.tools).toEqual(tools);
	});

	it("returns agent details on success", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({
				items: [{ externalId: "my-agent", name: "My Agent", model: "gpt-4" }],
			}),
		} as Response);

		const result = await getAgentDetails(mockClient, "my-agent");
		expect(result?.external_id).toBe("my-agent");
		expect(result?.model).toBe("gpt-4");
	});

	it("returns null when items array is empty (agent not found)", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			json: async () => ({ items: [] }),
		} as Response);
		const result = await getAgentDetails(mockClient, "missing");
		expect(result).toBeNull();
	});

	it("returns null when client is null", async () => {
		const result = await getAgentDetails(null, "agent");
		expect(result).toBeNull();
	});

	it("throws when the agent lookup response is not ok", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 500,
			text: async () => "server error",
		} as Response);
		await expect(getAgentDetails(mockClient, "agent")).rejects.toThrow("500");
	});

	it("throws the network error when the agent lookup request fails", async () => {
		const network = new Error("Network");
		vi.mocked(fetch).mockRejectedValueOnce(network);
		await expect(getAgentDetails(mockClient, "agent")).rejects.toBe(network);
	});
});

describe("agentChat", () => {
	beforeEach(() => {
		vi.stubGlobal("fetch", vi.fn());
	});
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("returns text on success", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			status: 200,
			json: async () => ({
				response: {
					messages: [{ content: { text: "Bearing failure" } }],
				},
			}),
		} as Response);

		const result = await agentChat(mockClient, "agent-id", "classify this");
		expect("text" in result && result.text).toBe("Bearing failure");
	});

	it("returns error on non-ok response", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 400,
			text: async () => "Bad request",
		} as Response);

		const result = await agentChat(mockClient, "agent-id", "classify");
		expect("error" in result).toBe(true);
	});

	it("returns error when client is null", async () => {
		const result = await agentChat(null, "agent-id", "classify");
		expect("error" in result && result.error).toContain("not available");
	});

	it("returns error on network failure", async () => {
		vi.mocked(fetch).mockRejectedValueOnce(new Error("Network down"));
		const result = await agentChat(mockClient, "agent-id", "classify");
		expect("error" in result && result.error).toContain("Network error");
	});
});
