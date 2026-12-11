import { afterEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";

import { DATA_RETRIEVAL_REF_RESOURCE_DEFS } from "@/services/dataRetrievalTypes";
import { getViewPropertyKey, getViews } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { enrichEvidence } from "./enrichEvidence";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

const FILE_VIEW_KEY = getViewPropertyKey(getViews().file);
const TIMESERIES_VIEW_KEY = getViewPropertyKey(getViews().timeSeries);
const ASSET_VIEW_KEY = getViewPropertyKey(getViews().asset);
const EQUIPMENT_VIEW_KEY = getViewPropertyKey(getViews().equipment);

function makeNode(
	externalId: string,
	space: string,
	viewSpace: string,
	viewKey: string,
	props: Record<string, unknown>
) {
	return {
		externalId,
		space,
		instanceType: "node" as const,
		properties: {
			[viewSpace]: {
				[viewKey]: props,
			},
		},
	};
}

describe(enrichEvidence.name, () => {
	it("returns empty evidence unchanged without calling CDF", async () => {
		const retrieve = vi.fn();
		const client = createMockCogniteClient({ instances: { retrieve } });
		const evidence: ParsedEvidence = {
			files: [],
			timeSeries: [],
			workOrders: [],
			notifications: [],
			assets: [],
		};

		await expect(enrichEvidence(client, evidence)).resolves.toEqual(evidence);
		expect(retrieve).not.toHaveBeenCalled();
	});

	it("enriches files, time series, and related assets with name and description", async () => {
		const retrieve = vi.fn(
			(request: {
				items?: Array<{ externalId: string }>;
				sources: Array<{ source: { externalId: string } }>;
			}) => {
				const requestedIds = new Set(
					(request.items ?? []).map((item) => item.externalId)
				);
				const viewExternalId = request.sources[0]?.source.externalId;
				const items = [];
				if (
					viewExternalId === getViews().file.externalId &&
					requestedIds.has("f1")
				) {
					items.push(
						makeNode("f1", "sp", getViews().file.space, FILE_VIEW_KEY, {
							name: "Manual",
							description: "Ops manual",
						})
					);
				}
				if (
					viewExternalId === getViews().timeSeries.externalId &&
					requestedIds.has("ts1")
				) {
					items.push(
						makeNode(
							"ts1",
							"sp",
							getViews().timeSeries.space,
							TIMESERIES_VIEW_KEY,
							{
								name: "Vibration",
								description: "Pump vibration",
							}
						)
					);
				}
				if (
					viewExternalId === getViews().asset.externalId &&
					requestedIds.has("a1")
				) {
					items.push(
						makeNode("a1", "sp", getViews().asset.space, ASSET_VIEW_KEY, {
							name: "Upstream asset",
							description: "Feed line",
						})
					);
				}
				if (
					viewExternalId === getViews().equipment.externalId &&
					requestedIds.has("eq1")
				) {
					items.push(
						makeNode(
							"eq1",
							"sp",
							getViews().equipment.space,
							EQUIPMENT_VIEW_KEY,
							{
								name: "Pump",
								description: "Primary pump",
							}
						)
					);
				}
				return Promise.resolve({ items });
			}
		);
		const client = createMockCogniteClient({ instances: { retrieve } });

		const enriched = await enrichEvidence(client, {
			files: [{ space: "sp", externalId: "f1" }],
			timeSeries: [{ space: "sp", externalId: "ts1" }],
			workOrders: [],
			notifications: [],
			assets: [
				{ space: "sp", externalId: "a1", type: "asset" },
				{ space: "sp", externalId: "eq1", type: "equipment" },
			],
		});

		expect(enriched.files[0]).toMatchObject({
			externalId: "f1",
			name: "Manual",
			description: "Ops manual",
		});
		expect(enriched.timeSeries[0]).toMatchObject({
			externalId: "ts1",
			name: "Vibration",
			description: "Pump vibration",
		});
		expect(enriched.assets[0]).toMatchObject({
			externalId: "a1",
			name: "Upstream asset",
			description: "Feed line",
		});
		expect(enriched.assets[1]).toMatchObject({
			externalId: "eq1",
			name: "Pump",
			description: "Primary pump",
		});
		expect(retrieve).toHaveBeenCalled();
	});

	it("uses title when name is missing and configured in nameProperties", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				viewMappings: {
					...base.viewMappings,
					file: {
						...base.viewMappings.file,
						nameProperties: ["name", "title"],
					},
				},
			})
		);
		try {
			const retrieve = vi.fn(() =>
				Promise.resolve({
					items: [
						makeNode("f1", "sp", getViews().file.space, FILE_VIEW_KEY, {
							title: "Titled manual",
						}),
					],
				})
			);
			const client = createMockCogniteClient({ instances: { retrieve } });

			const enriched = await enrichEvidence(client, {
				files: [{ space: "sp", externalId: "f1" }],
				timeSeries: [],
				workOrders: [],
				notifications: [],
				assets: [],
			});

			expect(enriched.files[0]?.name).toBe("Titled manual");
		} finally {
			installAppConfig(createMockAppConfig());
		}
	});

	it("falls back to externalId when CDF has no name", async () => {
		const retrieve = vi.fn(() =>
			Promise.resolve({
				items: [
					makeNode(
						"ts1",
						"sp",
						getViews().timeSeries.space,
						TIMESERIES_VIEW_KEY,
						{}
					),
				],
			})
		);
		const client = createMockCogniteClient({ instances: { retrieve } });

		const enriched = await enrichEvidence(client, {
			files: [],
			timeSeries: [{ space: "sp", externalId: "ts1" }],
			workOrders: [],
			notifications: [],
			assets: [],
		});

		expect(enriched.timeSeries[0]?.name).toBe("ts1");
	});

	it("returns every registry ref list even when empty", async () => {
		const retrieve = vi.fn();
		const client = createMockCogniteClient({ instances: { retrieve } });

		const enriched = await enrichEvidence(client, {
			files: [],
			timeSeries: [],
			workOrders: [],
			notifications: [],
			assets: [],
		});

		for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
			expect(enriched[def.id]).toEqual([]);
		}
	});

	describe("batching and fallback metadata", () => {
		afterEach(() => installAppConfig(createMockAppConfig()));

		it("batches related-asset retrieve calls by instanceRetrieveBatchSize and falls back to mimeType and externalId", async () => {
			installAppConfig(
				createMockAppConfigWithLimits({ instanceRetrieveBatchSize: 1 })
			);
			const retrieve = vi.fn(
				(request: {
					items?: Array<{ externalId: string }>;
					sources: Array<{ source: { externalId: string } }>;
				}) => {
					const ids = (request.items ?? []).map((item) => item.externalId);
					const viewId = request.sources[0]?.source.externalId;
					if (viewId === getViews().file.externalId && ids.includes("f-mime")) {
						return Promise.resolve({
							items: [
								makeNode("f-mime", "sp", getViews().file.space, FILE_VIEW_KEY, {
									mimeType: "application/pdf",
								}),
							],
						});
					}
					if (viewId === getViews().asset.externalId && ids.includes("a-1")) {
						return Promise.resolve({
							items: [
								makeNode("a-1", "sp", getViews().asset.space, ASSET_VIEW_KEY, {
									name: "Asset via name",
								}),
							],
						});
					}
					if (viewId === getViews().asset.externalId && ids.includes("a-2")) {
						return Promise.resolve({
							items: [
								{
									externalId: "a-2",
									space: "sp",
									instanceType: "node" as const,
								},
							],
						});
					}
					return Promise.resolve({ items: [] });
				}
			);
			const client = createMockCogniteClient({ instances: { retrieve } });

			const enriched = await enrichEvidence(client, {
				files: [{ space: "sp", externalId: "f-mime" }],
				timeSeries: [{ space: "sp", externalId: "missing-ts" }],
				workOrders: [],
				notifications: [],
				assets: [
					{ space: "sp", externalId: "a-1", type: "asset" },
					{ space: "sp", externalId: "a-2", type: "asset" },
				],
			});

			expect(enriched.files[0]?.description).toBe("application/pdf");
			expect(enriched.timeSeries[0]).toEqual({
				space: "sp",
				externalId: "missing-ts",
			});
			expect(enriched.assets[0]?.name).toBe("Asset via name");
			expect(enriched.assets[1]?.name).toBe("a-2");
		});

		it("keeps un-enriched refs when a batch retrieve fails instead of rejecting", async () => {
			installAppConfig(
				createMockAppConfigWithLimits({ instanceRetrieveBatchSize: 1 })
			);
			const consoleErrorSpy = vi
				.spyOn(console, "error")
				.mockImplementation(() => {});
			const retrieve = vi.fn(
				(request: {
					items?: Array<{ externalId: string }>;
					sources: Array<{ source: { externalId: string } }>;
				}) => {
					const ids = (request.items ?? []).map((item) => item.externalId);
					if (ids.includes("a-1")) {
						return Promise.reject(new Error("Batch failed"));
					}
					if (ids.includes("a-2")) {
						return Promise.resolve({
							items: [
								makeNode("a-2", "sp", getViews().asset.space, ASSET_VIEW_KEY, {
									name: "Pump 2",
									description: "Backup pump",
								}),
							],
						});
					}
					return Promise.resolve({ items: [] });
				}
			);
			const client = createMockCogniteClient({ instances: { retrieve } });

			try {
				const enriched = await enrichEvidence(client, {
					files: [],
					timeSeries: [],
					workOrders: [],
					notifications: [],
					assets: [
						{ space: "sp", externalId: "a-1", type: "asset" },
						{ space: "sp", externalId: "a-2", type: "asset" },
					],
				});

				expect(enriched.assets[0]).toEqual({
					space: "sp",
					externalId: "a-1",
					type: "asset",
					name: "a-1",
				});
				expect(enriched.assets[1]).toMatchObject({
					externalId: "a-2",
					name: "Pump 2",
					description: "Backup pump",
				});
				expect(consoleErrorSpy).toHaveBeenCalled();
			} finally {
				consoleErrorSpy.mockRestore();
			}
		});

		it("resolves renamed name and description properties from viewMappings", async () => {
			const base = createMockAppConfig();
			installAppConfig(
				createMockAppConfig({
					viewMappings: {
						...base.viewMappings,
						file: {
							...base.viewMappings.file,
							nameProperties: ["label"],
							descriptionProperty: "summary",
						},
						asset: {
							...base.viewMappings.asset,
							nameProperties: ["label"],
							descriptionProperty: "summary",
						},
					},
				})
			);
			const retrieve = vi.fn(
				(request: {
					items?: Array<{ externalId: string }>;
					sources: Array<{ source: { externalId: string } }>;
				}) => {
					const viewId = request.sources[0]?.source.externalId;
					if (viewId === getViews().file.externalId) {
						return Promise.resolve({
							items: [
								makeNode(
									"f-custom",
									"sp",
									getViews().file.space,
									FILE_VIEW_KEY,
									{
										label: "Custom File Label",
										summary: "Custom File Summary",
									}
								),
							],
						});
					}
					if (viewId === getViews().asset.externalId) {
						return Promise.resolve({
							items: [
								makeNode(
									"a-custom",
									"sp",
									getViews().asset.space,
									ASSET_VIEW_KEY,
									{
										label: "Custom Asset Label",
										summary: "Custom Asset Summary",
									}
								),
							],
						});
					}
					return Promise.resolve({ items: [] });
				}
			);
			const client = createMockCogniteClient({ instances: { retrieve } });

			const enriched = await enrichEvidence(client, {
				files: [{ space: "sp", externalId: "f-custom" }],
				timeSeries: [],
				workOrders: [],
				notifications: [],
				assets: [{ space: "sp", externalId: "a-custom", type: "asset" }],
			});

			expect(enriched.files[0]).toMatchObject({
				externalId: "f-custom",
				name: "Custom File Label",
				description: "Custom File Summary",
			});
			expect(enriched.assets[0]).toMatchObject({
				externalId: "a-custom",
				name: "Custom Asset Label",
				description: "Custom Asset Summary",
			});
		});
	});
});
