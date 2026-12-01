import { describe, expect, it, vi } from "vitest";
import { loadConfigFromCdf, saveConfigToCdf } from "../services/configService";
import { mockClient } from "../testing/mockFactories";
import type { ConfigData } from "../types";
import { DEFAULT_CONFIG } from "../types";

const makeClient = () =>
	mockClient({
		project: "demo",
		getBaseUrl: () => "https://api.cognitedata.com",
		getDefaultRequestHeaders: () => ({ Authorization: "Bearer t" }),
		files: {
			retrieve: vi
				.fn()
				.mockResolvedValue([
					{ id: 42, externalId: "work_order_config_demo", uploaded: true },
				]),
			getDownloadUrls: vi
				.fn()
				.mockResolvedValue([
					{ downloadUrl: "https://files.example.com/config.json" },
				]),
			upload: vi.fn().mockResolvedValue(undefined),
		},
	});

vi.stubGlobal("fetch", vi.fn());

describe("loadConfigFromCdf", () => {
	it("returns null when client is null", async () => {
		expect(await loadConfigFromCdf(null)).toBeNull();
	});

	it("returns null when the file is missing", async () => {
		const client = makeClient();
		(client.files.retrieve as ReturnType<typeof vi.fn>).mockRejectedValueOnce({
			status: 404,
		});
		expect(await loadConfigFromCdf(client)).toBeNull();
	});

	it("throws when the file download fails", async () => {
		const client = makeClient();
		(client.files.retrieve as ReturnType<typeof vi.fn>).mockRejectedValueOnce(
			new Error("network")
		);
		await expect(loadConfigFromCdf(client)).rejects.toThrow("network");
	});

	it("throws when downloaded JSON is invalid", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			status: 200,
			text: async () => "not json",
		} as Response);
		await expect(loadConfigFromCdf(client)).rejects.toThrow();
	});

	it("returns parsed config on success", async () => {
		const client = makeClient();
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			text: async () =>
				JSON.stringify({
					model_space: "my_space",
					model_external_id: "WorkOrder",
					model_version: "v1",
					work_order_instance_space: "instances",
					work_order_view_external_id: "WO",
					work_order_text_fields: ["name"],
					path_to_asset_class_work_orders: "assetClass",
					work_order_classification_field: "classification",
					asset_classes: [],
					failure_modes: [],
				}),
		} as Response);

		const config = await loadConfigFromCdf(client);
		expect(config?.model_space).toBe("my_space");
	});
});

describe("saveConfigToCdf", () => {
	it("returns null when client is null", async () => {
		expect(await saveConfigToCdf(null, DEFAULT_CONFIG)).toBeNull();
	});

	it("calls files.upload and returns externalId", async () => {
		const client = makeClient();
		const config: ConfigData = {
			...DEFAULT_CONFIG,
			model_space: "test_space",
		};

		const result = await saveConfigToCdf(client, config);
		expect(result).toContain("work_order_config_demo");
		expect(client.files.upload).toHaveBeenCalledOnce();
	});

	it("retries files.upload once when it rejects with status 429", async () => {
		const client = makeClient();
		const upload = client.files.upload as ReturnType<typeof vi.fn>;
		upload
			.mockReset()
			.mockRejectedValueOnce({ status: 429, headers: { "retry-after": "0" } })
			.mockResolvedValueOnce(undefined);

		const result = await saveConfigToCdf(client, DEFAULT_CONFIG);

		expect(result).toContain("work_order_config_demo");
		expect(upload).toHaveBeenCalledTimes(2);
	});
});
