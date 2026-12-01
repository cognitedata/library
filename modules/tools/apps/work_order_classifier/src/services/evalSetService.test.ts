import { describe, expect, it, vi } from "vitest";
import {
	addToEvalSet,
	getEvalSetTestNames,
	getEvalSetYamlContent,
	getTestNameForWorkOrder,
} from "../services/evalSetService";
import { mockClient } from "../testing/mockFactories";
import type { ConfigData, WorkOrder } from "../types";
import { DEFAULT_CONFIG } from "../types";

const SAMPLE_YAML = `
author: Work Order Classifier
tests:
  work_order_wo-001:
    steps:
      - some message
    expected_results:
      - "Classification: Bearing Failure"
      - "Reasoning: worn bearing"
`;

const makeClient = (_yamlContent: string | null = SAMPLE_YAML) =>
	mockClient({
		project: "demo",
		getBaseUrl: () => "https://api.cognitedata.com",
		getDefaultRequestHeaders: () => ({ Authorization: "Bearer t" }),
		files: {
			retrieve: vi
				.fn()
				.mockResolvedValue([
					{ id: 99, externalId: "demo_work_order_classifier_eval_set" },
				]),
			getDownloadUrls: vi
				.fn()
				.mockResolvedValue([
					{ downloadUrl: "https://files.example.com/eval.yaml" },
				]),
			upload: vi.fn().mockResolvedValue(undefined),
		},
	});

vi.stubGlobal("fetch", vi.fn());

const mockConfig: ConfigData = {
	...DEFAULT_CONFIG,
	failure_modes: [
		{
			name: "Bearing Failure",
			description: "Bearing",
			externalId: "bearing",
			relevant_asset_classes: [],
		},
	],
};

const mockWO: WorkOrder = {
	externalId: "wo-001",
	text: "Pump noise",
	asset_class: "Pump",
};

describe("getTestNameForWorkOrder", () => {
	it("uses externalId", () => {
		expect(getTestNameForWorkOrder(mockWO)).toBe("work_order_wo-001");
	});

	it("falls back to id", () => {
		expect(
			getTestNameForWorkOrder({
				...mockWO,
				externalId: undefined,
				id: "42",
			} as WorkOrder)
		).toBe("work_order_42");
	});

	it("falls back to unknown", () => {
		expect(
			getTestNameForWorkOrder({
				...mockWO,
				externalId: undefined,
				id: undefined,
			} as WorkOrder)
		).toBe("work_order_unknown");
	});
});

describe("getEvalSetTestNames", () => {
	it("returns empty set when client is null", async () => {
		const names = await getEvalSetTestNames(null);
		expect(names.size).toBe(0);
	});

	it("returns test names from YAML", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () => SAMPLE_YAML,
		} as Response);

		const names = await getEvalSetTestNames(client);
		expect(names.has("work_order_wo-001")).toBe(true);
	});

	it("returns empty set when file not found", async () => {
		const client = makeClient();
		(client.files.retrieve as ReturnType<typeof vi.fn>).mockRejectedValueOnce(
			new Error("Not found")
		);
		const names = await getEvalSetTestNames(client);
		expect(names.size).toBe(0);
	});
});

describe("getEvalSetYamlContent", () => {
	it("returns null when client is null", async () => {
		expect(await getEvalSetYamlContent(null)).toBeNull();
	});

	it("returns serialised YAML on success", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () => SAMPLE_YAML,
		} as Response);

		const content = await getEvalSetYamlContent(client);
		expect(content).toContain("work_order_wo-001");
	});
});

describe("addToEvalSet", () => {
	it("returns success false when client is null", async () => {
		const result = await addToEvalSet(
			null,
			mockConfig,
			mockWO,
			{ failure_mode_name: "Bearing Failure", reasoning: "worn" },
			"Pump noise",
			"gpt-4",
			"agent-id"
		);
		expect(result.success).toBe(false);
	});

	it("adds entry and returns test_name on success", async () => {
		const client = makeClient();
		// First fetch: load existing eval set
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () => SAMPLE_YAML,
		} as Response);

		const result = await addToEvalSet(
			client,
			mockConfig,
			{ ...mockWO, externalId: "wo-new" },
			{ failure_mode_name: "Bearing Failure", reasoning: "worn" },
			"Pump noise",
			"gpt-4",
			"agent-id"
		);
		expect(result.success).toBe(true);
		expect(result.test_name).toBe("work_order_wo-new");
		expect(client.files.upload).toHaveBeenCalledOnce();
	});

	it("retries files.upload once when it rejects with status 429", async () => {
		const client = makeClient();
		const upload = client.files.upload as ReturnType<typeof vi.fn>;
		upload
			.mockReset()
			.mockRejectedValueOnce({ status: 429, headers: { "retry-after": "0" } })
			.mockResolvedValueOnce(undefined);
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () => SAMPLE_YAML,
		} as Response);

		const result = await addToEvalSet(
			client,
			mockConfig,
			{ ...mockWO, externalId: "wo-retry" },
			{ failure_mode_name: "Bearing Failure", reasoning: "worn" },
			"Pump noise",
			"gpt-4",
			"agent-id"
		);

		expect(result.success).toBe(true);
		expect(result.test_name).toBe("work_order_wo-retry");
		expect(upload).toHaveBeenCalledTimes(2);
	});
});
