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

	it("falls back to id when externalId is blank", () => {
		expect(
			getTestNameForWorkOrder({
				...mockWO,
				externalId: "  ",
				id: " 42 ",
			} as WorkOrder)
		).toBe("work_order_42");
	});

	it("prefixes the space when present", () => {
		expect(
			getTestNameForWorkOrder({
				...mockWO,
				space: " sp_wo ",
				externalId: " wo-001 ",
			} as WorkOrder)
		).toBe("work_order_sp_wo_wo-001");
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

describe("getEvalSetTestNames failures", () => {
	it("returns an empty set for corrupt YAML", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () => ":::not yaml[",
		} as Response);
		expect((await getEvalSetTestNames(client)).size).toBe(0);
	});
});

describe("getEvalSetYamlContent", () => {
	it.each([":::not yaml[", "hello"])(
		"rejects invalid YAML %j",
		async (text) => {
			const client = makeClient();
			vi.mocked(fetch).mockResolvedValueOnce({
				ok: true,
				text: async () => text,
			} as Response);
			await expect(getEvalSetYamlContent(client)).rejects.toThrow(
				"Invalid eval set YAML format"
			);
		}
	);

	it("uses a whitespace/hyphen normalised file external id", async () => {
		const client = mockClient({
			project: "My Project-1",
			getBaseUrl: () => "https://api.cognitedata.com",
			getDefaultRequestHeaders: () => ({}),
			files: {
				retrieve: vi.fn().mockResolvedValue([]),
				getDownloadUrls: vi.fn(),
				upload: vi.fn(),
			},
		});
		await getEvalSetYamlContent(client, "base");
		expect(client.files.retrieve).toHaveBeenCalledWith([
			{ externalId: "my_project_1_base" },
		]);
	});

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

describe("addToEvalSet read failures", () => {
	const args = [
		mockConfig,
		mockWO,
		{ failure_mode_name: "Bearing Failure", reasoning: "worn" },
		"Pump noise",
		"gpt-4",
		"agent-id",
	] as const;

	it("does not upload when files.retrieve fails with 503", async () => {
		const client = makeClient();
		(client.files.retrieve as ReturnType<typeof vi.fn>).mockRejectedValue({
			status: 503,
		});
		const result = await addToEvalSet(client, ...args);
		expect(result.success).toBe(false);
		expect(client.files.upload).not.toHaveBeenCalled();
	});

	it("does not upload when the download fails with 429", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 429,
			text: async () => "",
		} as Response);
		const result = await addToEvalSet(client, ...args);
		expect(result.success).toBe(false);
		expect(client.files.upload).not.toHaveBeenCalled();
	});

	it("does not upload when the existing YAML is corrupt", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () => "hello",
		} as Response);
		const result = await addToEvalSet(client, ...args);
		expect(result.success).toBe(false);
		expect(result.message).toBe("Invalid eval set YAML format");
		expect(client.files.upload).not.toHaveBeenCalled();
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
