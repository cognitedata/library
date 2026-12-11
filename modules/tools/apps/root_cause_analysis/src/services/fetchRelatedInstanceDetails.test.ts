import { afterEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { getRelatedAssetView } from "@/services/cdfViews";
import { getViewPropertyKey } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import {
	fetchRelatedInstanceDetails,
	fetchRelatedInstancesWithView,
} from "./fetchRelatedInstanceDetails";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

const ASSET_VIEW_KEY = getViewPropertyKey({
	type: "view",
	space: getRelatedAssetView("asset").space,
	externalId: getRelatedAssetView("asset").externalId,
	version: getRelatedAssetView("asset").version,
});
const EQUIPMENT_VIEW_KEY = getViewPropertyKey({
	type: "view",
	space: getRelatedAssetView("equipment").space,
	externalId: getRelatedAssetView("equipment").externalId,
	version: getRelatedAssetView("equipment").version,
});

describe(fetchRelatedInstanceDetails.name, () => {
	it("retrieves CogniteAsset properties when type is asset", async () => {
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: "cdf_cdm",
					externalId: "asset-001",
					properties: {
						[getRelatedAssetView("asset").space]: {
							[ASSET_VIEW_KEY]: {
								name: "Feed line",
								description: "Upstream asset",
								equipClass: "Line",
							},
						},
					},
				},
			],
		});
		const sdk = { instances: { retrieve } };

		const result = await fetchRelatedInstanceDetails(sdk as never, {
			space: "cdf_cdm",
			externalId: "asset-001",
			type: "asset",
		});

		expect(retrieve).toHaveBeenCalledWith(
			expect.objectContaining({
				sources: [
					expect.objectContaining({
						source: expect.objectContaining({ externalId: "CogniteAsset" }),
					}),
				],
			})
		);
		expect(result).toMatchObject({
			externalId: "asset-001",
			name: "Feed line",
			description: "Upstream asset",
			properties: {
				name: "Feed line",
				description: "Upstream asset",
				equipClass: "Line",
			},
		});
	});

	it("retrieves CogniteAsset properties when type is equipment", async () => {
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: "cdf_cdm",
					externalId: "pump-001",
					properties: {
						[getRelatedAssetView("equipment").space]: {
							[EQUIPMENT_VIEW_KEY]: {
								name: "Feed Pump",
								description: "Centrifugal pump",
								serialNumber: "SN-42",
								manufacturer: "ACME",
							},
						},
					},
				},
			],
		});
		const sdk = { instances: { retrieve } };

		const result = await fetchRelatedInstanceDetails(sdk as never, {
			space: "cdf_cdm",
			externalId: "pump-001",
			type: "equipment",
		});

		expect(retrieve).toHaveBeenCalledWith(
			expect.objectContaining({
				sources: [
					expect.objectContaining({
						source: {
							type: "view",
							space: getRelatedAssetView("equipment").space,
							externalId: "CogniteAsset",
							version: getRelatedAssetView("equipment").version,
						},
					}),
				],
			})
		);
		expect(result).toMatchObject({
			externalId: "pump-001",
			name: "Feed Pump",
			description: "Centrifugal pump",
			properties: {
				serialNumber: "SN-42",
				manufacturer: "ACME",
			},
		});
	});

	it("schedules retrieve through cdfTaskRunner", async () => {
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: "cdf_cdm",
					externalId: "asset-001",
					properties: {
						[getRelatedAssetView("asset").space]: {
							[ASSET_VIEW_KEY]: { name: "Feed line" },
						},
					},
				},
			],
		});
		const sdk = { instances: { retrieve } };
		const schedule = vi.spyOn(cdfTaskRunner, "schedule");

		await fetchRelatedInstanceDetails(sdk as never, {
			space: "cdf_cdm",
			externalId: "asset-001",
			type: "asset",
		});

		expect(schedule).toHaveBeenCalledTimes(1);
		expect(retrieve).toHaveBeenCalledOnce();
	});

	it("throws when the instance is not found", async () => {
		const sdk = {
			instances: {
				retrieve: vi.fn().mockResolvedValue({ items: [] }),
			},
		};

		await expect(
			fetchRelatedInstanceDetails(sdk as never, {
				space: "cdf_cdm",
				externalId: "missing",
				type: "equipment",
			})
		).rejects.toThrow("Equipment not found");
	});

	describe("batching and fallback fields", () => {
		afterEach(() => installAppConfig(createMockAppConfig()));

		it("returns empty map for empty input and batches by instanceRetrieveBatchSize with fallback names", async () => {
			const base = createMockAppConfigWithLimits({
				instanceRetrieveBatchSize: 1,
			});
			installAppConfig(
				createMockAppConfig({
					...base,
					viewMappings: {
						...base.viewMappings,
						asset: {
							...base.viewMappings.asset,
							nameProperties: ["name", "description"],
						},
					},
				})
			);
			const retrieve = vi
				.fn()
				.mockResolvedValueOnce({
					items: [
						{
							space: "cdf_cdm",
							externalId: "a-desc",
							properties: {
								[getRelatedAssetView("asset").space]: {
									[ASSET_VIEW_KEY]: { description: "Description as name" },
								},
							},
						},
					],
				})
				.mockResolvedValueOnce({
					items: [{ space: "cdf_cdm", externalId: "a-bare" }],
				});
			const sdk = { instances: { retrieve } } as never;

			const empty = await fetchRelatedInstancesWithView(sdk, [], "asset");
			expect(empty.size).toBe(0);
			expect(retrieve).not.toHaveBeenCalled();

			const map = await fetchRelatedInstancesWithView(
				sdk,
				[
					{ space: "cdf_cdm", externalId: "a-desc" },
					{ space: "cdf_cdm", externalId: "a-bare" },
				],
				"asset"
			);
			expect(retrieve).toHaveBeenCalledTimes(2);
			expect(map.get("cdf_cdm:a-desc")?.name).toBe("Description as name");
			expect(map.get("cdf_cdm:a-bare")?.name).toBe("a-bare");
		});

		it("resolves renamed name and description properties from viewMappings", async () => {
			const base = createMockAppConfig();
			installAppConfig(
				createMockAppConfig({
					viewMappings: {
						...base.viewMappings,
						asset: {
							...base.viewMappings.asset,
							nameProperties: ["label"],
							descriptionProperty: "summary",
						},
					},
				})
			);
			const retrieve = vi.fn().mockResolvedValue({
				items: [
					{
						space: "cdf_cdm",
						externalId: "a-renamed",
						properties: {
							[getRelatedAssetView("asset").space]: {
								[ASSET_VIEW_KEY]: {
									label: "Custom Asset Label",
									summary: "Custom Asset Summary",
								},
							},
						},
					},
				],
			});
			const sdk = { instances: { retrieve } } as never;

			const result = await fetchRelatedInstanceDetails(sdk, {
				space: "cdf_cdm",
				externalId: "a-renamed",
				type: "asset",
			});

			expect(result).toMatchObject({
				externalId: "a-renamed",
				name: "Custom Asset Label",
				description: "Custom Asset Summary",
			});
		});
	});
});
