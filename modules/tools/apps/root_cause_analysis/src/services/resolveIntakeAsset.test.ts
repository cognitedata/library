import { describe, expect, it, vi } from "vitest";

import {
	resolveAssetFromRef,
	resolvedAssetToSummary,
} from "./resolveIntakeAsset";

const mockFetchAssetDetails = vi.fn();

// Module-level service boundary; isolates intake asset resolution from CDF fetches
vi.mock("@/services/fetchAssetDetails", () => ({
	fetchAssetDetails: (...args: unknown[]) => mockFetchAssetDetails(...args),
}));

describe(resolvedAssetToSummary.name, () => {
	it("maps resolved asset fields and trims sourceId", () => {
		expect(
			resolvedAssetToSummary({
				space: "cdf_cdm",
				externalId: "pump-1",
				name: "Pump",
				description: "Feed pump",
				properties: { sourceId: "  TAG-1  " },
			})
		).toEqual({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Pump",
			description: "Feed pump",
			sourceId: "TAG-1",
		});
	});
});

describe(resolveAssetFromRef.name, () => {
	it("delegates to fetchAssetDetails and maps result", async () => {
		mockFetchAssetDetails.mockResolvedValue({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Pump",
			description: "Feed pump",
			properties: {},
		});

		await expect(
			resolveAssetFromRef({} as never, "cdf_cdm", "pump-1")
		).resolves.toEqual({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Pump",
			description: "Feed pump",
		});
	});
});
