import { describe, expect, it, vi } from "vitest";
import { getAppConfig } from "@/app-config/runtime";
import {
	classifyWorkOrder,
	getWorkOrderById,
	getWorkOrdersWithAssetFilter,
	updateWorkOrderClassification,
} from "../services/classifierService";
import { mockClient } from "../testing/mockFactories";
import type { ConfigData } from "../types";
import { DEFAULT_CONFIG } from "../types";

const BASE_CONFIG: ConfigData = {
	...DEFAULT_CONFIG,
	model_space: "my_space",
	model_external_id: "WorkOrder",
	model_version: "v1",
	work_order_instance_space: "instances",
	work_order_view_external_id: "WorkOrder",
	work_order_text_fields: ["name", "description"],
	path_to_asset_class_work_orders: "assetClass",
	work_order_classification_field: "classification",
	failure_modes: [
		{
			name: "Bearing Failure",
			description: "Bearing failed",
			externalId: "bearing_failure",
			relevant_asset_classes: ["Pump"],
		},
	],
	asset_classes: [
		{ name: "Pump", description: "Pump equipment", externalId: null },
	],
};

const makeQueryResult = (items: Record<string, unknown>[]) => ({
	items: {
		workOrders: items.map((props) => ({
			instanceType: "node",
			space: "instances",
			externalId: props.externalId ?? "wo-001",
			properties: {
				my_space: {
					"WorkOrder/v1": props,
				},
			},
		})),
	},
});

const makeClient = (queryResult = makeQueryResult([])) =>
	mockClient({
		project: "demo",
		getBaseUrl: () => "https://api.cognitedata.com",
		getDefaultRequestHeaders: () => ({ Authorization: "Bearer t" }),
		instances: {
			query: vi.fn().mockResolvedValue(queryResult),
			upsert: vi.fn().mockResolvedValue({ items: [] }),
		},
	});

vi.stubGlobal("fetch", vi.fn());

describe("getWorkOrdersWithAssetFilter", () => {
	it("rejects when client is null", async () => {
		await expect(
			getWorkOrdersWithAssetFilter(null, BASE_CONFIG, 10, [])
		).rejects.toThrow("Client not ready");
	});

	it("returns work orders from DMS query", async () => {
		const client = makeClient(
			makeQueryResult([
				{ name: "WO-001", description: "Pump noise", assetClass: "Pump" },
			])
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			BASE_CONFIG,
			10,
			[]
		);
		expect(result).toHaveLength(1);
		expect(result[0].name).toBe("WO-001");
		expect(result[0].asset_class).toBe("Pump");
		expect(result[0].asset_class_unresolved).toBe(false);
	});

	it("marks work orders whose asset class is missing", async () => {
		const client = makeClient(
			makeQueryResult([{ name: "WO-001", description: "No class" }])
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			BASE_CONFIG,
			10,
			[]
		);
		expect(result[0].asset_class).toBeUndefined();
		expect(result[0].asset_class_unresolved).toBe(true);
	});

	it("skips the asset-class filter and warns when a multi-segment path has no related views", async () => {
		const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
		const config: ConfigData = {
			...BASE_CONFIG,
			path_to_asset_class_work_orders: "assets,assetClass,name",
		};
		const client = makeClient(
			makeQueryResult([{ name: "WO-001", description: "Pump" }])
		);
		const result = await getWorkOrdersWithAssetFilter(client, config, 10, [
			"Pump",
		]);
		const callArg = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		expect(JSON.stringify(callArg)).not.toContain("nested");
		expect(callArg?.with.workOrders).toMatchObject({
			nodes: {
				filter: {
					and: [
						{ equals: { property: ["node", "space"], value: "instances" } },
						{
							hasData: [
								{
									type: "view",
									space: "my_space",
									externalId: "WorkOrder",
									version: "v1",
								},
							],
						},
					],
				},
			},
		});
		expect(result).toHaveLength(1);
		expect(warn).toHaveBeenCalled();
		warn.mockRestore();
	});

	it("passes a 3-element asset class filter server-side for single-segment path", async () => {
		const client = makeClient(
			makeQueryResult([{ name: "WO-001", description: "Pump" }])
		);
		await getWorkOrdersWithAssetFilter(client, BASE_CONFIG, 10, ["Pump"]);
		expect(client.instances.query).toHaveBeenCalledOnce();
		const callArg = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		expect(JSON.stringify(callArg?.with.workOrders)).toContain(
			JSON.stringify({
				in: {
					property: ["my_space", "WorkOrder/v1", "assetClass"],
					values: ["Pump"],
				},
			})
		);
	});

	it("sets limit, sort and hasData on the work order result set", async () => {
		const client = makeClient(makeQueryResult([]));
		await getWorkOrdersWithAssetFilter(client, BASE_CONFIG, 7, []);
		const callArg = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		expect(callArg).not.toHaveProperty("parameters.limit");
		expect(callArg?.with.workOrders.limit).toBe(7);
		expect(callArg?.with.workOrders.sort).toEqual([
			{ property: ["node", "createdTime"], direction: "descending" },
		]);
		expect(JSON.stringify(callArg?.with.workOrders)).toContain("hasData");
	});

	it("stops when nextCursor has no entry for the work order set", async () => {
		const mockQuery = vi.fn().mockResolvedValue({
			...makeQueryResult([{ name: "WO-1", description: "d" }]),
			nextCursor: { related0: "stray" },
		});
		const client = mockClient({
			...makeClient(),
			instances: { query: mockQuery, upsert: vi.fn() },
		});
		await getWorkOrdersWithAssetFilter(client, BASE_CONFIG, 10, []);
		expect(mockQuery).toHaveBeenCalledTimes(1);
	});

	it("advances only the work order cursor", async () => {
		const mockQuery = vi
			.fn()
			.mockResolvedValueOnce({
				...makeQueryResult([{ name: "WO-1", description: "d" }]),
				nextCursor: { workOrders: "c1", related0: "stray" },
			})
			.mockResolvedValueOnce(makeQueryResult([]));
		const client = mockClient({
			...makeClient(),
			instances: { query: mockQuery, upsert: vi.fn() },
		});
		await getWorkOrdersWithAssetFilter(client, BASE_CONFIG, 10, []);
		expect(mockQuery.mock.calls[1]?.[0].cursors).toEqual({
			workOrders: "c1",
		});
	});

	it("paginates until limit reached", async () => {
		const page1Items = Array.from({ length: 5 }, (_, i) => ({
			name: `WO-${i}`,
			description: "desc",
		}));
		const mockQuery = vi
			.fn()
			.mockResolvedValueOnce({
				...makeQueryResult(page1Items),
				nextCursor: { workOrders: "cursor-1" },
			})
			.mockResolvedValueOnce(makeQueryResult([]));

		const client = mockClient({
			...makeClient(),
			instances: { query: mockQuery, upsert: vi.fn() },
		});

		await getWorkOrdersWithAssetFilter(client, BASE_CONFIG, 10, []);
		expect(mockQuery).toHaveBeenCalledTimes(2);
	});
});

const CHAINED_CONFIG: ConfigData = {
	...BASE_CONFIG,
	path_to_asset_class_work_orders: "assets,assetClass,name",
	path_to_asset_class_related_views: [
		{ space: "asset_space", externalId: "Asset", version: "v1" },
		{ space: "class_space", externalId: "AssetClass", version: "v1" },
	],
};

function leafNode(name: unknown) {
	return {
		instanceType: "node",
		space: "class_space",
		externalId: "ac-1",
		properties: {
			class_space: {
				"AssetClass/v1": name === undefined ? {} : { name },
			},
		},
	};
}

function classNode(externalId: string, name: unknown) {
	return {
		instanceType: "node",
		space: "class_space",
		externalId,
		properties: {
			class_space: {
				"AssetClass/v1": name === undefined ? {} : { name },
			},
		},
	};
}

function assetNode(externalId: string, classExternalId: string | null) {
	return {
		instanceType: "node",
		space: "asset_space",
		externalId,
		properties: {
			asset_space: {
				"Asset/v1":
					classExternalId == null
						? {}
						: {
								assetClass: {
									space: "class_space",
									externalId: classExternalId,
								},
							},
			},
		},
	};
}

function linkedWorkOrder(name: string, assetExternalId: string) {
	return {
		name,
		description: name,
		externalId: name,
		assets: { space: "asset_space", externalId: assetExternalId },
	};
}

function chainedQuery(workOrders: Record<string, unknown>[], related: unknown) {
	return {
		items: {
			...makeQueryResult(workOrders).items,
			related0: [],
			related1: related,
		},
	};
}

function linkedQuery(
	workOrders: Record<string, unknown>[],
	assets: unknown,
	classes: unknown
) {
	return {
		items: {
			...makeQueryResult(workOrders).items,
			related0: assets,
			related1: classes,
		},
	};
}

describe("getWorkOrdersWithAssetFilter chained asset class", () => {
	it("resolves the asset class from an array leaf result set", async () => {
		const client = makeClient(
			linkedQuery(
				[
					{
						name: "WO-001",
						description: "Pump noise",
						externalId: "WO-001",
						assets: { space: "asset_space", externalId: "asset-1" },
					},
				],
				[assetNode("asset-1", "ac-1")],
				[classNode("ac-1", "Pump")]
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			10,
			[]
		);
		expect(result).toHaveLength(1);
		expect(result[0].asset_class).toBe("Pump");
		expect(result[0].asset_class_unresolved).toBe(false);
	});

	it("reads a leaf result set shaped as an items object", async () => {
		const client = makeClient(
			linkedQuery(
				[
					{
						name: "WO-001",
						description: "Pump noise",
						externalId: "WO-001",
						assets: { space: "asset_space", externalId: "asset-1" },
					},
				],
				{ items: [assetNode("asset-1", "ac-1")] },
				{ items: [classNode("ac-1", "Valve")] }
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			10,
			[]
		);
		expect(result[0].asset_class).toBe("Valve");
		expect(result[0].asset_class_unresolved).toBe(false);
	});

	it("marks a blank or missing leaf name unresolved", async () => {
		const client = makeClient(
			chainedQuery(
				[
					{ name: "WO-blank", description: "blank" },
					{ name: "WO-missing", description: "missing" },
					{ name: "WO-null-leaf", description: "null leaf" },
				],
				{ items: [leafNode("   "), leafNode(undefined), null] }
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			10,
			[]
		);
		expect(result.map((row) => row.asset_class_unresolved)).toEqual([
			true,
			true,
			true,
		]);
		expect(result.every((row) => row.asset_class == null)).toBe(true);
	});

	it("throws when the related result set is not a list of nodes", async () => {
		const client = makeClient(
			chainedQuery([{ name: "WO-001", description: "Pump" }], {
				items: "not-a-list",
			})
		);
		await expect(
			getWorkOrdersWithAssetFilter(client, CHAINED_CONFIG, 10, [])
		).rejects.toThrow("related result set was missing");
	});

	it("resolves two work orders that share one asset without throwing", async () => {
		const client = makeClient(
			linkedQuery(
				[
					linkedWorkOrder("WO-001", "asset-shared"),
					linkedWorkOrder("WO-002", "asset-shared"),
				],
				[assetNode("asset-shared", "ac-pump")],
				[classNode("ac-pump", "Pump")]
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			10,
			[]
		);
		expect(result.map((row) => row.asset_class)).toEqual(["Pump", "Pump"]);
		expect(result.every((row) => row.asset_class_unresolved === false)).toBe(
			true
		);
	});

	it("marks only the work order whose asset class leaf is missing", async () => {
		const client = makeClient(
			linkedQuery(
				[
					linkedWorkOrder("WO-001", "asset-a"),
					linkedWorkOrder("WO-002", "asset-b"),
				],
				[assetNode("asset-a", "ac-pump"), assetNode("asset-b", "ac-missing")],
				[classNode("ac-pump", "Pump")]
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			10,
			[]
		);
		expect(result.map((row) => row.name)).toEqual(["WO-001", "WO-002"]);
		expect(result[0]?.asset_class).toBe("Pump");
		expect(result[1]?.asset_class == null).toBe(true);
		expect(result.map((row) => row.asset_class_unresolved)).toEqual([
			false,
			true,
		]);
	});

	it("selects the property that links each related result set to the next", async () => {
		const client = makeClient(
			linkedQuery(
				[linkedWorkOrder("WO-001", "asset-shared")],
				[assetNode("asset-shared", "ac-pump")],
				[classNode("ac-pump", "Pump")]
			)
		);
		await getWorkOrdersWithAssetFilter(client, CHAINED_CONFIG, 10, []).catch(
			() => undefined
		);
		const query = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		expect(query?.select.related0?.sources?.[0]?.properties).toEqual([
			"assetClass",
		]);
		expect(query?.select.related1?.sources?.[0]?.properties).toEqual(["name"]);
	});

	it("throws when a related result set is missing", async () => {
		const client = makeClient(
			chainedQuery([{ name: "WO-001", description: "Pump" }], undefined)
		);
		await expect(
			getWorkOrdersWithAssetFilter(client, CHAINED_CONFIG, 10, [])
		).rejects.toThrow("related result set was missing");
	});
});

describe("getWorkOrdersWithAssetFilter client-side multi-hop filter", () => {
	const assets = [
		assetNode("asset-p", "ac-pump"),
		assetNode("asset-v", "ac-v"),
	];
	const classes = [classNode("ac-pump", "Pump"), classNode("ac-v", "Valve")];

	it("filters resolved rows client-side without nested filters", async () => {
		const client = makeClient(
			linkedQuery(
				[
					linkedWorkOrder("WO-V", "asset-v"),
					linkedWorkOrder("WO-P", "asset-p"),
				],
				assets,
				classes
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			10,
			["pump"]
		);
		expect(result.map((row) => row.name)).toEqual(["WO-P"]);
		const callArg = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		expect(JSON.stringify(callArg)).not.toContain("nested");
		expect(callArg?.with.workOrders.limit).toBe(getAppConfig().fetch.pageLimit);
		expect(callArg?.with.related0?.limit).toBe(getAppConfig().fetch.pageLimit);
		expect(callArg?.with.related1?.limit).toBe(getAppConfig().fetch.pageLimit);
	});

	it("keeps paging until enough rows match", async () => {
		const mockQuery = vi
			.fn()
			.mockResolvedValueOnce({
				...linkedQuery([linkedWorkOrder("WO-V", "asset-v")], assets, classes),
				nextCursor: { workOrders: "c1", related0: "stray" },
			})
			.mockResolvedValueOnce(
				linkedQuery(
					[
						linkedWorkOrder("WO-P1", "asset-p"),
						linkedWorkOrder("WO-P2", "asset-p"),
					],
					assets,
					classes
				)
			);
		const client = mockClient({
			...makeClient(),
			instances: { query: mockQuery, upsert: vi.fn() },
		});
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			2,
			["Pump"]
		);
		expect(mockQuery).toHaveBeenCalledTimes(2);
		expect(mockQuery.mock.calls[1]?.[0].cursors).toEqual({ workOrders: "c1" });
		expect(result.map((row) => row.name)).toEqual(["WO-P1", "WO-P2"]);
	});

	it("slices matches to the limit", async () => {
		const client = makeClient(
			linkedQuery(
				[
					linkedWorkOrder("WO-P1", "asset-p"),
					linkedWorkOrder("WO-P2", "asset-p"),
				],
				assets,
				classes
			)
		);
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			1,
			["Pump"]
		);
		expect(result.map((row) => row.name)).toEqual(["WO-P1"]);
	});

	it("caps pages at 20 when nothing matches", async () => {
		const mockQuery = vi.fn().mockResolvedValue({
			...linkedQuery([linkedWorkOrder("WO-V", "asset-v")], assets, classes),
			nextCursor: { workOrders: "more" },
		});
		const client = mockClient({
			...makeClient(),
			instances: { query: mockQuery, upsert: vi.fn() },
		});
		const result = await getWorkOrdersWithAssetFilter(
			client,
			CHAINED_CONFIG,
			5,
			["Pump"]
		);
		expect(result).toEqual([]);
		expect(mockQuery).toHaveBeenCalledTimes(20);
	});
});

describe("path splitting and view ref fallbacks", () => {
	it("splits dot-separated paths like comma-separated ones", async () => {
		const clientDot = makeClient(
			linkedQuery([linkedWorkOrder("WO-P", "asset-p")], [], [])
		);
		const clientComma = makeClient(
			linkedQuery([linkedWorkOrder("WO-P", "asset-p")], [], [])
		);
		const dot = {
			...CHAINED_CONFIG,
			path_to_asset_class_work_orders: "assets.assetClass.name",
		};
		await getWorkOrdersWithAssetFilter(clientDot, dot, 10, []);
		await getWorkOrdersWithAssetFilter(clientComma, CHAINED_CONFIG, 10, []);
		expect(vi.mocked(clientDot.instances.query).mock.calls[0]?.[0]).toEqual(
			vi.mocked(clientComma.instances.query).mock.calls[0]?.[0]
		);
		expect(
			vi.mocked(clientDot.instances.query).mock.calls[0]?.[0].with.related0
		).toBeDefined();
	});

	it("falls back to defaults for blank model_space, version and view id", async () => {
		const client = makeClient(makeQueryResult([]));
		const config: ConfigData = {
			...BASE_CONFIG,
			model_space: "  ",
			model_version: "",
			work_order_view_external_id: " ",
		};
		await getWorkOrdersWithAssetFilter(client, config, 10, []);
		const callArg = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		const source = callArg?.select.workOrders?.sources?.[0]?.source;
		expect(source?.space).toBeTruthy();
		expect(source?.version).toBeTruthy();
		expect(source?.externalId).toBeTruthy();
		expect(source?.space.trim()).toBe(source?.space);
	});
});

describe("getWorkOrderById", () => {
	it("uses 3-element refs for lookup fields and hasData", async () => {
		const client = makeClient(makeQueryResult([]));
		const config: ConfigData = {
			...BASE_CONFIG,
			work_order_lookup_fields: ["name", "externalId"],
		};
		await getWorkOrderById(client, config, "WO-1");
		const callArg = vi.mocked(client.instances.query).mock.calls[0]?.[0];
		const filter = callArg?.with.workOrders.nodes.filter;
		expect(filter).toEqual({
			and: [
				{ equals: { property: ["node", "space"], value: "instances" } },
				{
					hasData: [
						{
							type: "view",
							space: "my_space",
							externalId: "WorkOrder",
							version: "v1",
						},
					],
				},
				{
					or: [
						{
							equals: {
								property: ["my_space", "WorkOrder/v1", "name"],
								value: "WO-1",
							},
						},
						{ equals: { property: ["node", "externalId"], value: "WO-1" } },
					],
				},
			],
		});
		expect(callArg?.with.workOrders.sort).toBeUndefined();
	});

	it("returns null when no match", async () => {
		const client = makeClient(makeQueryResult([]));
		const result = await getWorkOrderById(client, BASE_CONFIG, "WO-999");
		expect(result).toBeNull();
	});

	it("returns work order when found", async () => {
		const client = makeClient(
			makeQueryResult([
				{ name: "WO-001", description: "Bearing noise", assetClass: "Pump" },
			])
		);
		const result = await getWorkOrderById(client, BASE_CONFIG, "WO-001");
		expect(result).not.toBeNull();
		expect(result?.name).toBe("WO-001");
	});

	it("rejects when client is null", async () => {
		await expect(getWorkOrderById(null, BASE_CONFIG, "WO-001")).rejects.toThrow(
			"Client not ready"
		);
	});
});

describe("updateWorkOrderClassification", () => {
	it("returns success false when client is null", async () => {
		const result = await updateWorkOrderClassification(
			null,
			BASE_CONFIG,
			"WO-001",
			"bearing_failure"
		);
		expect(result.success).toBe(false);
	});

	it("returns success false when classification field not configured", async () => {
		const config = { ...BASE_CONFIG, work_order_classification_field: "" };
		const client = makeClient();
		const result = await updateWorkOrderClassification(
			client,
			config,
			"WO-001",
			"bearing_failure"
		);
		expect(result.success).toBe(false);
		expect(result.error).toContain("Classification field");
	});

	it("trims space, externalId and classification field", async () => {
		const client = makeClient();
		const config = {
			...BASE_CONFIG,
			work_order_instance_space: "  sp_wo  ",
			work_order_classification_field: "  sourceContext  ",
		};
		const result = await updateWorkOrderClassification(
			client,
			config,
			"  WO-1  ",
			"bearing_failure"
		);
		expect(result.success).toBe(true);
		const item = vi.mocked(client.instances.upsert).mock.calls[0]?.[0].items[0];
		expect(item?.space).toBe("sp_wo");
		expect(item?.externalId).toBe("WO-1");
		expect(item?.sources?.[0]?.properties).toEqual({
			sourceContext: "bearing_failure",
		});
	});

	it("returns an error for whitespace-only space or externalId", async () => {
		const client = makeClient();
		const blankSpace = await updateWorkOrderClassification(
			client,
			{ ...BASE_CONFIG, work_order_instance_space: "   " },
			"WO-1",
			"x"
		);
		const blankId = await updateWorkOrderClassification(
			client,
			BASE_CONFIG,
			"   ",
			"x"
		);
		const blankField = await updateWorkOrderClassification(
			client,
			{ ...BASE_CONFIG, work_order_classification_field: "   " },
			"WO-1",
			"x"
		);
		expect(blankSpace.success).toBe(false);
		expect(blankId.success).toBe(false);
		expect(blankField.error).toContain("Classification field");
		expect(client.instances.upsert).not.toHaveBeenCalled();
	});

	it("calls instances.upsert and returns success true", async () => {
		const client = makeClient();
		const result = await updateWorkOrderClassification(
			client,
			BASE_CONFIG,
			"WO-001",
			"bearing_failure"
		);
		expect(result.success).toBe(true);
		expect(client.instances.upsert).toHaveBeenCalledOnce();
		const upsertArg = (client.instances.upsert as ReturnType<typeof vi.fn>).mock
			.calls[0][0];
		expect(upsertArg.items[0].externalId).toBe("WO-001");
		expect(upsertArg.items[0].sources[0].properties.classification).toBe(
			"bearing_failure"
		);
	});

	it("returns error on upsert failure", async () => {
		const client = makeClient();
		(client.instances.upsert as ReturnType<typeof vi.fn>).mockRejectedValueOnce(
			new Error("DMS error")
		);
		const result = await updateWorkOrderClassification(
			client,
			BASE_CONFIG,
			"WO-001",
			"bearing_failure"
		);
		expect(result.success).toBe(false);
		expect(result.error).toBe("DMS error");
	});
});

describe("classifyWorkOrder", () => {
	it("calls agentChat and returns classification result", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: true,
			status: 200,
			json: async () => ({
				response: {
					messages: [
						{
							content: {
								text: '{"failure_mode_external_id": "bearing_failure", "reasoning": "bearing worn"}',
							},
						},
					],
				},
			}),
		} as Response);

		const client = makeClient();
		const result = await classifyWorkOrder(
			client,
			BASE_CONFIG,
			"Pump is making noise",
			"Pump",
			"my-agent"
		);
		expect(result.text).toContain("bearing_failure");
	});

	it("returns error response when agent errors", async () => {
		vi.mocked(fetch).mockResolvedValueOnce({
			ok: false,
			status: 500,
			text: async () => "Internal error",
		} as Response);

		const client = makeClient();
		const result = await classifyWorkOrder(
			client,
			BASE_CONFIG,
			"Pump noise",
			"Pump",
			"my-agent"
		);
		expect("error" in result).toBe(true);
	});

	it("returns error when client is null", async () => {
		const result = await classifyWorkOrder(
			null,
			BASE_CONFIG,
			"WO text",
			"Pump",
			"agent-id"
		);
		expect("error" in result).toBe(true);
	});
});
