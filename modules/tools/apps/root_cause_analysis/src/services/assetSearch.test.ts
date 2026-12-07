import type { CogniteClient, NodeOrEdge } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { CdfListNode } from "@/services/cdfInstanceQuery";

import * as cdfInstanceQuery from "@/services/cdfInstanceQuery";
import { getAssetSearchViews } from "@/services/cdfViews";
import { searchInstances } from "@/services/instancesSearch";
import { defined } from "@/test/defined";
import {
	mapNodeToAsset,
	searchAssetsByPrefix,
	searchAssetsWithAnd,
	searchAssetsWithOr,
} from "./assetSearch";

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

function makeListNode(
	externalId: string,
	props: Record<string, unknown> = {}
): CdfListNode {
	return {
		externalId,
		space: ASSET_VIEW.space,
		instanceType: "node",
		properties: {
			[ASSET_VIEW.space]: {
				[ASSET_VIEW_KEY]: props,
			},
		},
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

describe(mapNodeToAsset.name, () => {
	it("maps listed node properties to an asset search result", () => {
		const config = defined(getAssetSearchViews()[0]);

		expect(
			mapNodeToAsset(
				makeListNode("pump-a", { name: "Pump A", description: "Main pump" }),
				config
			)
		).toEqual({
			space: ASSET_VIEW.space,
			externalId: "pump-a",
			name: "Pump A",
			description: "Main pump",
		});
	});
});

describe(searchAssetsByPrefix.name, () => {
	beforeEach(() => {
		vi.spyOn(cdfInstanceQuery, "searchNodesByExternalIdPrefix").mockReset();
		vi.spyOn(cdfInstanceQuery, "searchNodesByViewPropertyPrefix").mockReset();
	});

	it("dedupes prefix matches across externalId and name legs", async () => {
		const node = makeListNode("pump-a", {
			name: "Pump A",
			description: "Main pump",
		});
		vi.spyOn(
			cdfInstanceQuery,
			"searchNodesByExternalIdPrefix"
		).mockResolvedValue([node]);
		vi.spyOn(
			cdfInstanceQuery,
			"searchNodesByViewPropertyPrefix"
		).mockResolvedValue([node]);

		const results = await searchAssetsByPrefix(sdk, "pump", 10);

		expect(results).toEqual([
			{
				space: ASSET_VIEW.space,
				externalId: "pump-a",
				name: "Pump A",
				description: "Main pump",
			},
		]);
	});
});

describe("assetPrefixSearchLimit from the config", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("uses the configured limit for each search leg when none is given", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ assetPrefixSearchLimit: 3 })
		);
		const byExternalId = vi
			.spyOn(cdfInstanceQuery, "searchNodesByExternalIdPrefix")
			.mockResolvedValue([]);
		vi.spyOn(
			cdfInstanceQuery,
			"searchNodesByViewPropertyPrefix"
		).mockResolvedValue([]);

		await searchAssetsByPrefix(sdk, "pump");

		expect(byExternalId).toHaveBeenLastCalledWith(
			sdk,
			expect.anything(),
			"pump",
			3
		);
	});

	it("resolves array displayNameProperties, enforces prefix result cap, and handles unmapped search items", async () => {
		const baseConfig = defined(getAssetSearchViews()[0]);
		const aliasMapped = mapNodeToAsset(
			makeListNode("pump-alias", {
				aliases: ["  ", "P-2201A"],
			}),
			{
				view: baseConfig.view,
				displayNameProperties: ["aliases"],
			}
		);
		expect(aliasMapped).toEqual({
			space: ASSET_VIEW.space,
			externalId: "pump-alias",
			name: "P-2201A",
			description: "",
		});

		const emptyAliasMapped = mapNodeToAsset(
			makeListNode("pump-no-alias", {
				aliases: ["  "],
			}),
			{
				view: baseConfig.view,
				displayNameProperties: ["aliases"],
			}
		);
		expect(emptyAliasMapped.name).toBe("pump-no-alias");

		vi.spyOn(
			cdfInstanceQuery,
			"searchNodesByExternalIdPrefix"
		).mockResolvedValue([
			makeListNode("pump-1", { name: "Pump 1" }),
			makeListNode("pump-2", { name: "Pump 2" }),
		]);
		vi.spyOn(
			cdfInstanceQuery,
			"searchNodesByViewPropertyPrefix"
		).mockResolvedValue([]);

		const capped = await searchAssetsByPrefix(sdk, "pump", 1);
		expect(capped).toHaveLength(1);
		expect(capped[0]?.externalId).toBe("pump-1");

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
