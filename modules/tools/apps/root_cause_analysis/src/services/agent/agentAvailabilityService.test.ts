import type { CogniteClient } from "@cognite/sdk";
import { CogniteError, HttpError } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import {
	ApiAgentAvailabilityService,
	checkAgentAvailability,
} from "./agentAvailabilityService";

function createAvailabilityTestClient(
	post: CogniteClient["post"] = vi.fn()
): CogniteClient {
	return createMockCogniteClient({
		post,
		authenticate: vi.fn().mockResolvedValue("token"),
	});
}

afterEach(() => {
	vi.restoreAllMocks();
});

describe(checkAgentAvailability.name, () => {
	it("reports missing agents when byids returns a subset", async () => {
		const client = createAvailabilityTestClient(
			vi.fn().mockResolvedValue({
				data: { items: [{ externalId: "agent_rca_data_retrieval" }] },
			})
		);

		const result = await checkAgentAvailability(client);

		expect(result.ok).toBe(false);
		expect(result.issues).toEqual([
			{ kind: "missing", agentIds: ["agent_rca_analysis"] },
		]);
	});

	it("returns ok when both configured agents exist", async () => {
		const post = vi.fn().mockResolvedValue({
			data: {
				items: [
					{ externalId: "agent_rca_data_retrieval" },
					{ externalId: "agent_rca_analysis" },
				],
			},
		});
		const client = createAvailabilityTestClient(post);

		const result = await checkAgentAvailability(client);

		expect(result).toEqual({ ok: true, issues: [] });
		expect(client.authenticate).toHaveBeenCalledOnce();
		expect(post).toHaveBeenCalledOnce();
	});

	it("surfaces request errors from the agents API", async () => {
		const client = createAvailabilityTestClient(
			vi.fn().mockRejectedValue(new CogniteError("not found", 404))
		);

		const result = await checkAgentAvailability(client);

		expect(result.ok).toBe(false);
		expect(result.issues[0]).toMatchObject({
			kind: "request",
			message: expect.stringContaining("404"),
		});
		expect(result.issues[0]).toMatchObject({
			message: expect.stringContaining("Deploy toolkit agents"),
		});
	});

	it("includes permission guidance for unauthorized agent lookup", async () => {
		const client = createAvailabilityTestClient(
			vi.fn().mockRejectedValue(new CogniteError("Unauthorized", 401))
		);

		const result = await checkAgentAvailability(client);

		expect(result.ok).toBe(false);
		expect(result.issues[0]).toMatchObject({
			kind: "request",
			message: expect.stringContaining("agents:read"),
		});
		expect(result.issues[0]).toMatchObject({
			message: expect.stringContaining("(see README.md)."),
		});
	});
});

describe(ApiAgentAvailabilityService.name, () => {
	it("authenticates before calling the agents byids API", async () => {
		const authenticate = vi.fn().mockResolvedValue("token");
		const post = vi.fn().mockResolvedValue({
			data: {
				items: [
					{ externalId: "agent_rca_data_retrieval" },
					{ externalId: "agent_rca_analysis" },
				],
			},
		});
		const client = createMockCogniteClient({ authenticate, post });

		await new ApiAgentAvailabilityService().checkAvailability(client);

		expect(authenticate).toHaveBeenCalledOnce();
		expect(post).toHaveBeenCalledOnce();
	});

	it("reports network failures as request issues", async () => {
		const client = createAvailabilityTestClient(
			vi.fn().mockRejectedValue(new Error("network down"))
		);

		const result = await new ApiAgentAvailabilityService().checkAvailability(
			client
		);

		expect(result.ok).toBe(false);
		expect(result.issues).toEqual([
			{ kind: "request", message: expect.stringContaining("network down") },
		]);
	});
});

describe("agent ids from config", () => {
	it("looks up the agent ids from the config", async () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			agents: {
				...base.agents,
				dataRetrievalExternalId: "custom_retrieval",
				rcaAnalysisExternalId: "custom_analysis",
			},
		});
		const client = createAvailabilityTestClient(
			vi.fn().mockResolvedValue({ data: { items: [] } })
		);

		const result = await new ApiAgentAvailabilityService().checkAvailability(
			client,
			config
		);

		expect(result.issues).toEqual([
			{ kind: "missing", agentIds: ["custom_retrieval", "custom_analysis"] },
		]);
	});

	it("sends the cdf-version header from config.agents.agentsApiVersion", async () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			agents: {
				...base.agents,
				agentsApiVersion: "v2-custom",
			},
		});
		const post = vi.fn().mockResolvedValue({
			data: {
				items: [
					{ externalId: base.agents.dataRetrievalExternalId },
					{ externalId: base.agents.rcaAnalysisExternalId },
				],
			},
		});
		const client = createAvailabilityTestClient(post);

		await new ApiAgentAvailabilityService().checkAvailability(client, config);

		expect(post).toHaveBeenCalledWith(
			"/api/v1/projects/test-project/ai/agents/byids",
			expect.objectContaining({
				headers: { "cdf-version": "v2-custom" },
			})
		);
	});

	it("schedules through cdfTaskRunner and retries a 429 once then reports ok", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const post = vi
			.fn()
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockImplementation(
				async (
					_path: string,
					opts: { data: { items: Array<{ externalId: string }> } }
				) => ({
					data: { items: opts.data.items },
				})
			);
		const client = createMockCogniteClient({
			post: post as CogniteClient["post"],
		});

		const status = await new ApiAgentAvailabilityService().checkAvailability(
			client
		);

		expect(scheduleSpy).toHaveBeenCalled();
		expect(status.ok).toBe(true);
		expect(post).toHaveBeenCalledTimes(2);
	});
});
