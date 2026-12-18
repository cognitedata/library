import type { CogniteClient, NodeOrEdge } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { getAssetSearchViews } from "@/services/cdfViews";
import { searchInstances } from "@/services/instancesSearch";
import { defined } from "@/test/defined";
import { searchAssetsWithAnd, searchAssetsWithOr } from "./assetSearch";

// Module-level service boundary; function under test imports it directly
vi.mock("@/services/instancesSearch", () => ({
	searchInstances: vi.fn(),
}));

const ASSET_VIEW = defined(getAssetSearchViews()[0]).view;
const ASSET_VIEW_KEY = `${ASSET_VIEW.externalId}/${ASSET_VIEW.version}`;
const sdk = {} as CogniteClient;

const SEARCH_NODE_DEFAULTS = {
	instanceType: "node" as const,
	createdTime: 0,
	lastUpdatedTime: 0,
	version: 1,
};

function makeAssetItem(
	externalId: string,
	props: Record<string, unknown> = {}
): NodeOrEdge {
	return {
		...SEARCH_NODE_DEFAULTS,
		externalId,
		space: ASSET_VIEW.space,
		properties: {
			[ASSET_VIEW.space]: {
				[ASSET_VIEW_KEY]: props,
			},
		} as NodeOrEdge["properties"],
	};
}

describe(searchAssetsWithAnd.name, () => {
	beforeEach(() => {
		vi.mocked(searchInstances).mockReset();
	});

	it("searches CogniteAsset with AND operator and configured properties", async () => {
		vi.mocked(searchInstances).mockResolvedValue({
			items: [
				makeAssetItem("pump-a", { name: "Pump A", description: "Main pump" }),
			],
		});

		const results = await searchAssetsWithAnd(sdk, "pump");

		expect(results).toEqual([
			{
				space: ASSET_VIEW.space,
				externalId: "pump-a",
				name: "Pump A",
				description: "Main pump",
			},
		]);
		expect(vi.mocked(searchInstances)).toHaveBeenCalledWith(
			sdk,
			expect.objectContaining({
				view: ASSET_VIEW,
				operator: "AND",
				properties: ["name", "description"],
			})
		);
	});

	it("falls back to externalId as display name when name is absent", async () => {
		vi.mocked(searchInstances).mockResolvedValue({
			items: [
				makeAssetItem("pump-tag", {
					aliases: ["P-2201A", "Feed Pump"],
					description: "Main feed pump",
				}),
			],
		});

		const results = await searchAssetsWithAnd(sdk, "p-2201");

		expect(results[0]?.name).toBe("pump-tag");
	});

	it("maps sourceId when present on the asset", async () => {
		vi.mocked(searchInstances).mockResolvedValue({
			items: [
				makeAssetItem("asset-1", {
					name: "Pump A",
					sourceId: "P-2201A",
				}),
			],
		});

		const results = await searchAssetsWithAnd(sdk, "p-2201");

		expect(results[0]?.sourceId).toBe("P-2201A");
	});
});

describe(searchAssetsWithOr.name, () => {
	beforeEach(() => {
		vi.mocked(searchInstances).mockReset();
	});

	it("searches CogniteAsset with OR operator", async () => {
		vi.mocked(searchInstances).mockResolvedValue({
			items: [
				makeAssetItem("pump-a", { name: "Pump A", description: "Main pump" }),
			],
		});

		await searchAssetsWithOr(sdk, "pump seal");

		expect(vi.mocked(searchInstances)).toHaveBeenCalledWith(
			sdk,
			expect.objectContaining({
				view: ASSET_VIEW,
				operator: "OR",
				properties: ["name", "description"],
			})
		);
	});
});

describe("searchAssetsWithAnd deduplication", () => {
	it("dedupes duplicate search items and falls back to externalId", async () => {
		vi.mocked(searchInstances).mockResolvedValueOnce({
			items: [
				{
					...SEARCH_NODE_DEFAULTS,
					externalId: "bare-item",
					space: ASSET_VIEW.space,
				} as NodeOrEdge,
				{
					...SEARCH_NODE_DEFAULTS,
					externalId: "bare-item",
					space: ASSET_VIEW.space,
				} as NodeOrEdge,
			],
		});
		const deduped = await searchAssetsWithAnd(sdk, "bare");
		expect(deduped).toHaveLength(1);
		expect(deduped[0]?.name).toBe("bare-item");
	});
});

describe("limits.intakeAssetResultLimit from config", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("passes limits.intakeAssetResultLimit as the per-view search limit", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ intakeAssetResultLimit: 7 })
		);
		vi.mocked(searchInstances).mockResolvedValue({ items: [] });

		await searchAssetsWithAnd(sdk, "pump");

		expect(vi.mocked(searchInstances)).toHaveBeenCalledWith(
			sdk,
			expect.objectContaining({ limit: 7 })
		);
	});
});
