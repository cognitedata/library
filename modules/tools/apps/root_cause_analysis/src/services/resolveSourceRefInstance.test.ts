import { beforeEach, describe, expect, it, vi } from "vitest";
import * as fetchInstanceDetails from "@/services/fetchInstanceDetails";
import * as fetchRelatedInstanceDetails from "@/services/fetchRelatedInstanceDetails";
import type { ResolvedAsset } from "@/types/asset";
import { resolveSourceRefsBatch } from "./resolveSourceRefInstance";

// Module-level service boundary; isolates source ref resolution from CDF fetches
vi.mock("@/services/fetchInstanceDetails", () => ({
	fetchInstanceDetails: vi.fn(),
}));

// Module-level service boundary; isolates source ref resolution from related instance fetches
vi.mock("@/services/fetchRelatedInstanceDetails", () => ({
	fetchRelatedInstancesWithView: vi.fn(),
}));

const mockClient = { project: "test" } as never;

function resolvedAsset(
	space: string,
	externalId: string,
	name: string
): ResolvedAsset {
	return {
		space,
		externalId,
		name,
		description: "",
		properties: {},
	};
}

describe("resolveSourceRefInstance", () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("resolveSourceRefsBatch groups registry refs by instance kind", async () => {
		vi.mocked(fetchInstanceDetails.fetchInstanceDetails)
			.mockResolvedValueOnce([
				{
					space: "cdf_cdm",
					externalId: "ts-1",
					name: "Pressure",
					properties: {},
				},
				{
					space: "cdf_cdm",
					externalId: "ts-2",
					name: "Temperature",
					properties: {},
				},
			])
			.mockResolvedValueOnce([
				{
					space: "cdf_cdm",
					externalId: "f-1",
					name: "Manual",
					properties: {},
				},
			]);

		const result = await resolveSourceRefsBatch(mockClient, [
			{ type: "timeseries", space: "cdf_cdm", externalId: "ts-1" },
			{ type: "file", space: "cdf_cdm", externalId: "f-1" },
			{ type: "timeseries", space: "cdf_cdm", externalId: "ts-2" },
		]);

		expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledTimes(2);
		expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledWith(
			mockClient,
			[
				{ space: "cdf_cdm", externalId: "ts-1" },
				{ space: "cdf_cdm", externalId: "ts-2" },
			],
			"timeSeries"
		);
		expect(fetchInstanceDetails.fetchInstanceDetails).toHaveBeenCalledWith(
			mockClient,
			[{ space: "cdf_cdm", externalId: "f-1" }],
			"file"
		);
		expect(result.registry.get("timeseries:cdf_cdm:ts-1")?.name).toBe(
			"Pressure"
		);
		expect(result.registry.get("file:cdf_cdm:f-1")?.name).toBe("Manual");
	});

	it("resolveSourceRefsBatch groups related asset refs by primary view", async () => {
		vi.mocked(
			fetchRelatedInstanceDetails.fetchRelatedInstancesWithView
		).mockImplementation(async (_client, refs, type) => {
			if (type !== "equipment") return new Map();
			return new Map(
				refs.map((ref) => [
					`${ref.space}:${ref.externalId}`,
					resolvedAsset(ref.space, ref.externalId, ref.externalId),
				])
			);
		});

		const result = await resolveSourceRefsBatch(mockClient, [
			{ type: "equipment", space: "cdf_cdm", externalId: "eq-1" },
			{ type: "equipment", space: "cdf_cdm", externalId: "eq-2" },
		]);

		expect(
			fetchRelatedInstanceDetails.fetchRelatedInstancesWithView
		).toHaveBeenCalledTimes(1);
		expect(
			fetchRelatedInstanceDetails.fetchRelatedInstancesWithView
		).toHaveBeenCalledWith(
			mockClient,
			[
				{ space: "cdf_cdm", externalId: "eq-1" },
				{ space: "cdf_cdm", externalId: "eq-2" },
			],
			"equipment"
		);
		expect(
			result.relatedAssets.get("equipment:cdf_cdm:eq-1")?.resolvedType
		).toBe("equipment");
		expect(
			result.relatedAssets.get("equipment:cdf_cdm:eq-2")?.resolvedType
		).toBe("equipment");
	});
});
