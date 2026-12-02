import { describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import { chatWithAgent } from "@/services/agent/agentChat";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

import {
	buildEvidenceRetrievalPrompt,
	callEvidenceRetrievalAgent,
	parseEvidenceAgentPayload,
} from "./evidenceRetrievalAgent";

// vi.mock: the agent call goes straight to the chat API, which needs a network.
vi.mock("@/services/agent/agentChat", () => ({ chatWithAgent: vi.fn() }));

describe("evidenceRetrievalAgent", () => {
	it("builds a structured retrieval prompt", () => {
		const prompt = buildEvidenceRetrievalPrompt({
			assetSpace: "cdf_cdm",
			assetExternalId: "pump-001",
			problemDescription: "High vibration",
		});

		expect(prompt).toContain("cdf_cdm");
		expect(prompt).toContain("pump-001");
		expect(prompt).toContain("High vibration");
		expect(prompt).toContain("notifications");
		expect(prompt).toContain("work_orders");
		expect(prompt).toContain("related_entities");
	});

	it("parses agent JSON payload into evidence refs", () => {
		const parsed = parseEvidenceAgentPayload({
			files: [{ space: "s1", externalId: "f1", name: "Manual" }],
			time_series: [{ space: "s1", externalId: "ts1", name: "Vibration" }],
			notifications: [{ space: "s1", externalId: "n1" }],
			work_orders: [{ space: "s1", externalId: "wo1" }],
			related_assets: [{ space: "s1", externalId: "eq1", type: "equipment" }],
		});

		expect(parsed.files).toHaveLength(1);
		expect(parsed.timeSeries).toHaveLength(1);
		expect(parsed.notifications).toHaveLength(1);
		expect(parsed.workOrders).toHaveLength(1);
		expect(parsed.assets[0]?.type).toBe("equipment");
	});

	it("deduplicates instance refs by space and externalId", () => {
		const parsed = parseEvidenceAgentPayload({
			files: [
				{ space: "s1", externalId: "f1" },
				{ space: "s1", externalId: "f1" },
			],
		});

		expect(parsed.files).toHaveLength(1);
	});
});

describe(callEvidenceRetrievalAgent.name, () => {
	it("chats with the data retrieval agent id from the config", async () => {
		vi.mocked(chatWithAgent).mockResolvedValue({
			text: '{"files": []}',
			raw: {
				agentId: "agent-1",
				agentExternalId: "custom_retrieval",
				response: { type: "result", messages: [] },
			},
			conversation: [],
		});
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			agents: { ...base.agents, dataRetrievalExternalId: "custom_retrieval" },
		});

		await callEvidenceRetrievalAgent(
			createMockCogniteClient(),
			{ assetSpace: "space", assetExternalId: "asset" },
			undefined,
			undefined,
			config
		);

		expect(chatWithAgent).toHaveBeenCalledWith(
			expect.anything(),
			"custom_retrieval",
			expect.any(String),
			expect.anything()
		);
	});
});
