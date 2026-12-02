import type { CogniteClient } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import {
	getAssetView,
	getFileView,
	getTimeSeriesView,
	getWorkOrderView,
} from "@/services/cdfViews";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { defined } from "@/test/defined";
import { getCanvasViewId, getViewKey } from "../config";
import * as apiHelpers from "../utils/api-helpers";
import {
	appendPlacedCanvasItems,
	createEmptyCanvas,
	extractClusterFromUrl,
	findCanvasesByName,
	findCanvasesByNamePrefix,
	generateCanvasLink,
	resetCanvasShell,
	resolveCanvasFusionLink,
	selectUniqueCanvasName,
	uniqueCanvasName,
} from "./canvas-builder";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

const mockInstances = {
	list: vi.fn(),
	upsert: vi.fn(),
	delete: vi.fn(),
};
const mockClient = { instances: mockInstances } as unknown as CogniteClient;

function canvasNode(
	externalId: string,
	space: string,
	name: string,
	properties?: unknown
) {
	return {
		externalId,
		space,
		properties: properties ?? {
			cdf_industrial_canvas: {
				[getViewKey(getCanvasViewId())]: { name },
			},
		},
	};
}

describe("generateCanvasLink", () => {
	it("generates a Fusion canvas URL", () => {
		const link = generateCanvasLink("canvas-abc", "my-project", "api", "acme");
		expect(link).toContain("acme.fusion.cognite.com");
		expect(link).toContain("canvas-abc");
		expect(link).toContain("my-project");
		expect(link).toContain("api.cognitedata.com");
	});

	it("uses default workspace when not provided", () => {
		const link = generateCanvasLink("cid", "proj", "cluster", "org");
		expect(link).toContain("industrial-tools");
	});

	it("uses custom workspace when provided", () => {
		const link = generateCanvasLink(
			"cid",
			"proj",
			"cluster",
			"org",
			"my-workspace"
		);
		expect(link).toContain("my-workspace");
	});
});

describe("cluster and Fusion settings from the config", () => {
	const base = createMockAppConfig();
	const config = createMockAppConfig({
		fusion: {
			...base.fusion,
			hostSuffix: ".my-fusion.example.com",
			canvasWorkspace: "my-canvas-ws",
		},
		cluster: {
			apiHostSuffix: "my-cluster.example.com",
			hostAliases: { "special.my-cluster.example.com": "alias-1" },
		},
	});

	it("builds the canvas link from the configured hosts and workspace", () => {
		const link = generateCanvasLink(
			"cid",
			"proj",
			"c1",
			"org",
			undefined,
			config
		);

		expect(link).toBe(
			"https://org.my-fusion.example.com/proj/industrial-canvas/canvas?canvasId=cid&cluster=c1.my-cluster.example.com&workspace=my-canvas-ws"
		);
	});

	it("extracts the cluster using the configured suffix and aliases", () => {
		expect(
			extractClusterFromUrl("https://west-1.my-cluster.example.com", config)
		).toBe("west-1");
		expect(
			extractClusterFromUrl("https://special.my-cluster.example.com", config)
		).toBe("alias-1");
	});
});

describe("extractClusterFromUrl", () => {
	it("extracts cluster name from full CDF base URL", () => {
		expect(extractClusterFromUrl("https://api.cognitedata.com")).toBe("api");
		expect(extractClusterFromUrl("https://westeurope-1.cognitedata.com")).toBe(
			"westeurope-1"
		);
	});
});

const DEFAULT_CANVAS_CONFIG = {
	canvasSpaceCanvas: "cdf_industrial_canvas",
	canvasSpaceInstance: "IndustrialCanvasInstanceSpace",
	canvasContainerCanvas: "Canvas",
	canvasInstanceContainerId: "FdmInstanceContainerReference",
	canvasAnnotationContainerId: "CanvasAnnotation",
	assetView: getAssetView(),
	resourceViews: {
		file: getFileView(),
		timeseries: getTimeSeriesView(),
	},
};

describe("findCanvasesByName", () => {
	beforeEach(() => {
		mockInstances.list.mockReset();
	});

	it("returns empty array for blank name", async () => {
		const result = await findCanvasesByName(mockClient, "   ");
		expect(result).toEqual([]);
		expect(mockInstances.list).not.toHaveBeenCalled();
	});

	it("returns matches with trimmed name verification", async () => {
		mockInstances.list.mockResolvedValueOnce({
			items: [
				canvasNode("canvas-1", "IndustrialCanvasInstanceSpace", "RCA - Pump"),
				canvasNode("canvas-2", "IndustrialCanvasInstanceSpace", "RCA - Other"),
			],
		});

		const result = await findCanvasesByName(mockClient, "RCA - Pump");

		expect(result).toEqual([
			{
				externalId: "canvas-1",
				space: "IndustrialCanvasInstanceSpace",
				name: "RCA - Pump",
			},
		]);
	});

	it("queries primary canvas roots only, excluding auto-save versions", async () => {
		mockInstances.list.mockResolvedValueOnce({ items: [] });

		await findCanvasesByName(mockClient, "RCA - Pump");

		expect(mockInstances.list).toHaveBeenCalledWith(
			expect.objectContaining({
				filter: {
					and: [
						{
							equals: {
								property: [
									"cdf_industrial_canvas",
									getViewKey(getCanvasViewId()),
									"name",
								],
								value: "RCA - Pump",
							},
						},
						{
							not: {
								exists: {
									property: [
										"cdf_industrial_canvas",
										"Canvas",
										"sourceCanvasId",
									],
								},
							},
						},
					],
				},
			})
		);
	});

	it("paginates through all result pages", async () => {
		mockInstances.list
			.mockResolvedValueOnce({
				items: [canvasNode("canvas-1", "sp", "RCA - Asset")],
				nextCursor: "page-2",
			})
			.mockResolvedValueOnce({
				items: [canvasNode("canvas-2", "sp", "RCA - Asset")],
			});

		const result = await findCanvasesByName(mockClient, "RCA - Asset");

		expect(result).toHaveLength(2);
		expect(mockInstances.list).toHaveBeenCalledTimes(2);
	});
});

describe("findCanvasesByNamePrefix", () => {
	beforeEach(() => {
		mockInstances.list.mockReset();
	});

	it("returns empty array for blank prefix", async () => {
		const result = await findCanvasesByNamePrefix(mockClient, "   ");
		expect(result).toEqual([]);
		expect(mockInstances.list).not.toHaveBeenCalled();
	});

	it("queries with a prefix filter on the canvas name", async () => {
		mockInstances.list.mockResolvedValueOnce({ items: [] });

		await findCanvasesByNamePrefix(mockClient, "RCA - Pump");

		expect(mockInstances.list).toHaveBeenCalledWith(
			expect.objectContaining({
				filter: {
					and: [
						{
							prefix: {
								property: [
									"cdf_industrial_canvas",
									getViewKey(getCanvasViewId()),
									"name",
								],
								value: "RCA - Pump",
							},
						},
						{
							not: {
								exists: {
									property: [
										"cdf_industrial_canvas",
										"Canvas",
										"sourceCanvasId",
									],
								},
							},
						},
					],
				},
			})
		);
	});

	it("returns all names sharing the prefix for in-memory selection", async () => {
		mockInstances.list.mockResolvedValueOnce({
			items: [
				canvasNode("c1", "sp", "RCA - Pump"),
				canvasNode("c2", "sp", "RCA - Pump (2)"),
				canvasNode("c3", "sp", "RCA - Pump Station 2"),
			],
		});

		const result = await findCanvasesByNamePrefix(mockClient, "RCA - Pump");

		expect(result).toHaveLength(3);
		expect(mockInstances.list).toHaveBeenCalledTimes(1);
	});

	it("paginates through all result pages", async () => {
		mockInstances.list
			.mockResolvedValueOnce({
				items: [canvasNode("c1", "sp", "RCA - Pump")],
				nextCursor: "page-2",
			})
			.mockResolvedValueOnce({
				items: [canvasNode("c2", "sp", "RCA - Pump (2)")],
			});

		const result = await findCanvasesByNamePrefix(mockClient, "RCA - Pump");

		expect(result).toHaveLength(2);
		expect(mockInstances.list).toHaveBeenCalledTimes(2);
	});
});

describe(selectUniqueCanvasName.name, () => {
	it("returns trimmed base name when unused", () => {
		expect(selectUniqueCanvasName([], "  RCA - Pump  ")).toBe("RCA - Pump");
	});

	it("appends numeric suffix when base name is taken", () => {
		expect(selectUniqueCanvasName(["RCA - Pump"], "RCA - Pump")).toBe(
			"RCA - Pump (2)"
		);
	});

	it("finds the first free suffix gap", () => {
		expect(
			selectUniqueCanvasName(
				["RCA - Pump", "RCA - Pump (2)", "RCA - Pump (4)"],
				"RCA - Pump"
			)
		).toBe("RCA - Pump (3)");
	});

	it("ignores names that merely share the prefix", () => {
		expect(
			selectUniqueCanvasName(
				["RCA - Pump Station 2", "RCA - Pumps"],
				"RCA - Pump"
			)
		).toBe("RCA - Pump");
	});

	it("handles asset names that already contain parentheses", () => {
		expect(
			selectUniqueCanvasName(["RCA - Pump (North)"], "RCA - Pump (North)")
		).toBe("RCA - Pump (North) (2)");
	});

	it("throws for blank base name", () => {
		expect(() => selectUniqueCanvasName([], "   ")).toThrow(
			"Canvas name cannot be empty"
		);
	});
});

describe("uniqueCanvasName", () => {
	beforeEach(() => {
		mockInstances.list.mockReset();
	});

	it("returns trimmed base name when unused", async () => {
		mockInstances.list.mockResolvedValueOnce({ items: [] });

		const name = await uniqueCanvasName(mockClient, "  RCA - Pump  ");

		expect(name).toBe("RCA - Pump");
		expect(mockInstances.list).toHaveBeenCalledTimes(1);
	});

	it("appends numeric suffix with a single prefix fetch", async () => {
		mockInstances.list.mockResolvedValueOnce({
			items: [
				canvasNode("c1", "sp", "RCA - Pump"),
				canvasNode("c2", "sp", "RCA - Pump Station 2"),
			],
		});

		const name = await uniqueCanvasName(mockClient, "RCA - Pump");

		expect(name).toBe("RCA - Pump (2)");
		expect(mockInstances.list).toHaveBeenCalledTimes(1);
	});

	it("finds first gap from a single prefix result set", async () => {
		mockInstances.list.mockResolvedValueOnce({
			items: [
				canvasNode("c1", "sp", "RCA - Pump"),
				canvasNode("c2", "sp", "RCA - Pump (2)"),
			],
		});

		const name = await uniqueCanvasName(mockClient, "RCA - Pump");

		expect(name).toBe("RCA - Pump (3)");
		expect(mockInstances.list).toHaveBeenCalledTimes(1);
	});

	it("reuses pre-fetched candidates without extra list calls", async () => {
		const name = await uniqueCanvasName(mockClient, "RCA - Pump", [
			{ externalId: "c1", space: "sp", name: "RCA - Pump" },
		]);

		expect(name).toBe("RCA - Pump (2)");
		expect(mockInstances.list).not.toHaveBeenCalled();
	});
});

describe("createEmptyCanvas", () => {
	const mockUpsert = vi.fn();
	const client = {
		profiles: {
			me: vi.fn().mockResolvedValue({
				email: "analyst@example.com",
				userIdentifier: "user-1",
			}),
		},
		instances: { upsert: mockUpsert, list: vi.fn(), delete: vi.fn() },
	} as unknown as CogniteClient;

	beforeEach(() => {
		mockUpsert.mockReset().mockResolvedValue({});
	});

	it("upserts the RCA solution tag then the root canvas node", async () => {
		await createEmptyCanvas(client, DEFAULT_CANVAS_CONFIG, "RCA - Pump");

		expect(mockUpsert).toHaveBeenCalledTimes(2);
		const tagUpsert = mockUpsert.mock.calls[0][0] as {
			items: Array<{ externalId?: string; space?: string }>;
		};
		expect(tagUpsert.items[0]?.externalId).toBe("rca-troubleshooting-rca");
		expect(tagUpsert.items[0]?.space).toBe("SolutionTagsInstanceSpace");

		const { items } = mockUpsert.mock.calls[1][0] as {
			items: Array<{
				instanceType?: string;
				externalId?: string;
				sources?: Array<{ properties?: Record<string, unknown> }>;
			}>;
		};
		expect(items).toHaveLength(1);
		expect(items[0]?.instanceType).toBe("node");
		expect(items[0]?.externalId).toBeDefined();
		expect(items[0]?.sources?.[0]?.properties?.createdBy).toBe("user-1");
		expect(items[0]?.sources?.[0]?.properties?.updatedBy).toBe("user-1");
		expect(items[0]?.sources?.[0]?.properties?.visibility).toBe("public");
		expect(items[0]?.sources?.[0]?.properties?.context).toEqual([]);
		expect(items[0]?.sources?.[0]?.properties?.solutionTags).toEqual([
			{
				externalId: "rca-troubleshooting-rca",
				space: "SolutionTagsInstanceSpace",
			},
		]);
	});
});

describe("resetCanvasShell", () => {
	const mockUpsert = vi.fn();
	const mockDelete = vi.fn();
	const mockList = vi.fn();
	const client = {
		instances: { list: mockList, upsert: mockUpsert, delete: mockDelete },
	} as unknown as CogniteClient;

	beforeEach(() => {
		mockUpsert.mockReset().mockResolvedValue({});
		mockDelete.mockReset().mockResolvedValue({});
		mockList.mockReset();
	});

	it("deletes child nodes and edges then upserts RCA tag and root", async () => {
		mockList
			.mockResolvedValueOnce({
				items: [{ externalId: "canvas-01_item-1", space: "sp" }],
			})
			.mockResolvedValueOnce({ items: [] });

		await resetCanvasShell(
			client,
			DEFAULT_CANVAS_CONFIG,
			"canvas-01",
			"RCA - Pump"
		);

		expect(mockDelete).toHaveBeenCalledOnce();
		expect(mockUpsert).toHaveBeenCalledTimes(2);
		const rootUpsert = mockUpsert.mock.calls[1][0] as {
			items: Array<{
				externalId?: string;
				sources?: Array<{ properties?: Record<string, unknown> }>;
			}>;
		};
		expect(rootUpsert.items[0]?.externalId).toBe("canvas-01");
		expect(rootUpsert.items[0]?.sources?.[0]?.properties?.solutionTags).toEqual(
			[
				{
					externalId: "rca-troubleshooting-rca",
					space: "SolutionTagsInstanceSpace",
				},
			]
		);
	});
});

describe("appendPlacedCanvasItems", () => {
	const mockUpsert = vi.fn();
	const mockList = vi.fn();
	const client = {
		profiles: {
			me: vi.fn().mockResolvedValue({
				email: "analyst@example.com",
				userIdentifier: "user-1",
			}),
		},
		instances: { upsert: mockUpsert, list: mockList, delete: vi.fn() },
	} as unknown as CogniteClient;

	beforeEach(() => {
		mockUpsert.mockReset().mockResolvedValue({});
		mockList.mockReset().mockResolvedValue({
			items: [
				{
					externalId: "canvas-01",
					space: "IndustrialCanvasInstanceSpace",
					properties: {
						cdf_industrial_canvas: {
							[getViewKey(getCanvasViewId())]: {
								name: "RCA - Pump",
								visibility: "public",
								createdBy: "user-1",
								context: [],
							},
						},
					},
				},
			],
		});
	});

	it("merges FILTERS context onto the canvas root after placing items", async () => {
		await appendPlacedCanvasItems(client, DEFAULT_CANVAS_CONFIG, "canvas-01", [
			{
				type: "fdmInstance",
				containerId: "FdmInstanceContainerReference",
				instanceExternalId: "wo-1",
				instanceSpace: "sp",
				viewExternalId: getWorkOrderView().externalId,
				viewSpace: getWorkOrderView().space,
				viewVersion: getWorkOrderView().version,
				label: "WO-1",
				x: 0,
				y: 0,
			},
		]);

		expect(mockUpsert).toHaveBeenCalledTimes(3);
		const rootUpsert = mockUpsert.mock.calls.find((call) => {
			const { items } = call[0] as {
				items: Array<{ externalId?: string }>;
			};
			return items[0]?.externalId === "canvas-01";
		});
		expect(rootUpsert).toBeDefined();
		const { items } = defined(rootUpsert)[0] as {
			items: Array<{
				externalId?: string;
				sources?: Array<{ properties?: Record<string, unknown> }>;
			}>;
		};
		const context = items[0]?.sources?.[0]?.properties?.context as Array<{
			payload: { filters: Array<{ properties: string[] }> };
		}>;

		expect(context[0]?.payload.filters[0]?.properties).toEqual([
			...defined(getWorkOrderView().canvas).displayProperties,
		]);
	});

	it("returns zero counts immediately when items list is empty", async () => {
		await expect(
			appendPlacedCanvasItems(client, DEFAULT_CANVAS_CONFIG, "canvas-01", [])
		).resolves.toEqual({ nodesWritten: 0, itemsRequested: 0 });
		expect(mockUpsert).not.toHaveBeenCalled();
	});

	it("chunks item upserts by upsertBatchSize and throws when canvas root is missing", async () => {
		installAppConfig(createMockAppConfigWithLimits({ upsertBatchSize: 1 }));
		mockList.mockResolvedValue({ items: [] });

		try {
			await expect(
				appendPlacedCanvasItems(client, DEFAULT_CANVAS_CONFIG, "missing-id", [
					{
						type: "fdmInstance",
						containerId: "FdmInstanceContainerReference",
						instanceExternalId: "wo-1",
						instanceSpace: "sp",
						viewExternalId: getWorkOrderView().externalId,
						viewSpace: getWorkOrderView().space,
						viewVersion: getWorkOrderView().version,
						label: "WO-1",
						x: 0,
						y: 0,
					},
				])
			).rejects.toThrow("Canvas not found: missing-id");
			// 1 node + 1 edge with upsertBatchSize=1 => 2 batch upsert calls before root lookup
			expect(mockUpsert).toHaveBeenCalledTimes(2);
		} finally {
			installAppConfig(createMockAppConfig());
		}
	});
});

describe("resetCanvasShell, uniqueCanvasName, and resolveCanvasFusionLink edge cases", () => {
	afterEach(() => {
		installAppConfig(createMockAppConfig());
		vi.restoreAllMocks();
		vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());
	});

	it("rejects empty names in resetCanvasShell and uniqueCanvasName, and chunks deletes by deleteBatchSize", async () => {
		installAppConfig(createMockAppConfigWithLimits({ deleteBatchSize: 1 }));
		const mockDelete = vi.fn().mockResolvedValue({});
		const mockUpsert = vi.fn().mockResolvedValue({});
		const mockList = vi
			.fn()
			.mockResolvedValueOnce({
				items: [
					{ externalId: "c1_n1", space: "sp" },
					{ externalId: "c1_n2", space: "sp" },
					{ externalId: "", space: "sp" },
				],
			})
			.mockResolvedValueOnce({ items: undefined });
		const client = {
			instances: { list: mockList, upsert: mockUpsert, delete: mockDelete },
		} as unknown as CogniteClient;

		await expect(
			resetCanvasShell(client, DEFAULT_CANVAS_CONFIG, "c1", "   ")
		).rejects.toThrow("Canvas name cannot be empty");
		await expect(uniqueCanvasName(client, "   ")).rejects.toThrow(
			"Canvas name cannot be empty"
		);

		await resetCanvasShell(client, DEFAULT_CANVAS_CONFIG, "c1", "Reset Name");
		expect(mockDelete).toHaveBeenCalledTimes(2);
	});

	it("throws when all 999 suffix candidates are taken", () => {
		const allTaken = [
			"Pump",
			...Array.from({ length: 998 }, (_, idx) => `Pump (${idx + 2})`),
		];
		expect(() => selectUniqueCanvasName(allTaken, "Pump")).toThrow(
			"Could not find unique canvas name"
		);
	});

	it("resolves Fusion canvas links from project metadata and falls back on lookup failure", async () => {
		vi.spyOn(apiHelpers, "cdfApiFetch").mockResolvedValueOnce({
			ok: true,
		} as Response);
		vi.spyOn(apiHelpers, "parseJsonResponse").mockResolvedValueOnce({
			organization: "acme-org",
		});

		const okClient = {
			getBaseUrl: () => "https://westeurope-1.cognitedata.com",
		} as unknown as CogniteClient;

		await expect(
			resolveCanvasFusionLink(okClient, "my-proj", "canvas-99")
		).resolves.toContain("https://acme-org.fusion.cognite.com/my-proj/");

		vi.spyOn(apiHelpers, "cdfApiFetch").mockRejectedValueOnce(
			new Error("offline")
		);
		const throwingUrlClient = {
			getBaseUrl: () => {
				throw new Error("no base url");
			},
		} as unknown as CogniteClient;

		await expect(
			resolveCanvasFusionLink(throwingUrlClient, "my-proj", "canvas-99")
		).resolves.toContain(
			"https://cognite.fusion.cognite.com/my-proj/industrial-canvas/canvas?canvasId=canvas-99&cluster=westeurope-1.cognitedata.com"
		);
	});
});
