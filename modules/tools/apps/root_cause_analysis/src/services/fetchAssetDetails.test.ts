import { describe, expect, it, vi } from "vitest";
import { getRelatedAssetView } from "@/services/cdfViews";
import { getViewPropertyKey } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { fetchAssetDetails } from "./fetchAssetDetails";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

const ASSET_VIEW_KEY = getViewPropertyKey({
	type: "view",
	space: getRelatedAssetView("asset").space,
	externalId: getRelatedAssetView("asset").externalId,
	version: getRelatedAssetView("asset").version,
});

describe("fetchAssetDetails", () => {
	it("retrieves asset properties and maps scalar fields", async () => {
		const sdk = {
			instances: {
				retrieve: vi.fn().mockResolvedValue({
					items: [
						{
							space: "cdf_cdm",
							externalId: "pump-001",
							properties: {
								[getRelatedAssetView("asset").space]: {
									[ASSET_VIEW_KEY]: {
										name: "Feed Pump",
										description: "Centrifugal pump",
										equipClass: "Pump",
										path: [{ externalId: "root" }],
									},
								},
							},
						},
					],
				}),
			},
		};

		const result = await fetchAssetDetails(sdk as never, {
			space: "cdf_cdm",
			externalId: "pump-001",
		});

		expect(result).toEqual({
			space: "cdf_cdm",
			externalId: "pump-001",
			name: "Feed Pump",
			description: "Centrifugal pump",
			properties: {
				name: "Feed Pump",
				description: "Centrifugal pump",
				equipClass: "Pump",
			},
		});
	});

	it("throws when the asset is not found", async () => {
		const sdk = {
			instances: {
				retrieve: vi.fn().mockResolvedValue({ items: [] }),
			},
		};

		await expect(
			fetchAssetDetails(sdk as never, {
				space: "cdf_cdm",
				externalId: "missing",
			})
		).rejects.toThrow("Asset not found");
	});
});
