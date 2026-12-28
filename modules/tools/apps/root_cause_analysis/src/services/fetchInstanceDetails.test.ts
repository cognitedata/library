import { afterEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";

import { getInstanceKindView } from "@/services/cdfViews";
import type { EnrichedInstance } from "@/services/fetchInstanceDetails";
import {
	enrichedToInstanceRef,
	extractLinkedAssetRefs,
	fetchInstanceDetails,
} from "@/services/fetchInstanceDetails";
import type * as FileCategoryModule from "@/services/fileCategory";
import { enrichInstancesWithFileCategories } from "@/services/fileCategory";
import { getViewPropertyKey } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

// Module-level service boundary; no DI parameter on the helper under test
vi.mock("@/services/fileCategory", async (importOriginal) => {
	const actual = await importOriginal<typeof FileCategoryModule>();
	return {
		...actual,
		enrichInstancesWithFileCategories: vi.fn(
			async (_client, instances: EnrichedInstance[]) => instances
		),
	};
});

const notificationViewKey = getViewPropertyKey(
	getInstanceKindView("notification")
);
const workOrderViewKey = getViewPropertyKey(getInstanceKindView("workOrder"));

describe(extractLinkedAssetRefs.name, () => {
	it("collects unique asset refs from configured relation fields", () => {
		const refs = extractLinkedAssetRefs(
			{
				assets: [{ space: "cdf_cdm", externalId: "a-1" }],
				asset: [{ space: "cdf_cdm", externalId: "a-1" }],
				mainAsset: [{ space: "cdf_cdm", externalId: "a-2" }],
			},
			["assets", "asset", "mainAsset"]
		);

		expect(refs).toEqual([
			{ space: "cdf_cdm", externalId: "a-1" },
			{ space: "cdf_cdm", externalId: "a-2" },
		]);
	});

	it("reads refs from connection list wrappers", () => {
		const refs = extractLinkedAssetRefs({
			assets: {
				items: [{ space: "cdf_cdm", externalId: "wrapped-asset" }],
			},
		});

		expect(refs).toEqual([{ space: "cdf_cdm", externalId: "wrapped-asset" }]);
	});
});

describe(fetchInstanceDetails.name, () => {
	it("retrieves notification instances and maps enriched properties", async () => {
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: getInstanceKindView("notification").space,
					externalId: "n-1",
					properties: {
						[getInstanceKindView("notification").space]: {
							[notificationViewKey]: {
								name: "Leak alarm",
								description: "Seal leak",
								sourceCreatedTime: "2026-07-01T12:00:00Z",
							},
						},
					},
				},
			],
		});
		const sdk = { instances: { retrieve } };

		const results = await fetchInstanceDetails(
			sdk as never,
			[{ space: getInstanceKindView("notification").space, externalId: "n-1" }],
			"notification"
		);

		expect(results).toEqual([
			expect.objectContaining({
				space: getInstanceKindView("notification").space,
				externalId: "n-1",
				name: "Leak alarm",
				description: "Seal leak",
				sourceCreatedTime: "2026-07-01T12:00:00Z",
				properties: {
					sourceCreatedTime: "2026-07-01T12:00:00Z",
				},
			}),
		]);
	});

	it("retrieves work order instances via WorkOrder from cdfViews", async () => {
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: getInstanceKindView("workOrder").space,
					externalId: "wo-1",
					properties: {
						[getInstanceKindView("workOrder").space]: {
							[workOrderViewKey]: {
								name: "PM02 inspection",
								description: "Routine check",
								scheduledStartTime: "2026-07-15T08:00:00Z",
							},
						},
					},
				},
			],
		});
		const sdk = { instances: { retrieve } };

		const results = await fetchInstanceDetails(
			sdk as never,
			[{ space: getInstanceKindView("workOrder").space, externalId: "wo-1" }],
			"workOrder"
		);

		expect(results).toEqual([
			expect.objectContaining({
				space: getInstanceKindView("workOrder").space,
				externalId: "wo-1",
				name: "PM02 inspection",
				description: "Routine check",
			}),
		]);
		expect(retrieve).toHaveBeenCalledWith(
			expect.objectContaining({
				sources: [
					expect.objectContaining({
						source: expect.objectContaining({
							space: getInstanceKindView("workOrder").space,
							externalId: getInstanceKindView("workOrder").externalId,
							version: getInstanceKindView("workOrder").version,
						}),
					}),
				],
			})
		);
	});

	it("skips refs with missing space and does not call retrieve for them", async () => {
		const retrieve = vi.fn().mockResolvedValue({ items: [] });
		const sdk = { instances: { retrieve } };
		const warn = vi.spyOn(console, "warn").mockImplementation(() => {});

		const results = await fetchInstanceDetails(
			sdk as never,
			[{ space: "  ", externalId: "missing-space" }],
			"notification"
		);

		expect(results).toEqual([]);
		expect(retrieve).not.toHaveBeenCalled();
		expect(warn).toHaveBeenCalled();
		warn.mockRestore();
	});

	it("enriches file instances and delegates category enrichment", async () => {
		const fileViewKey = getViewPropertyKey(getInstanceKindView("file"));
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: "cdf_cdm",
					externalId: "file-1",
					properties: {
						[getInstanceKindView("file").space]: {
							[fileViewKey]: {
								name: "Inspection report",
								description: "PDF",
							},
						},
					},
				},
			],
		});
		const sdk = { instances: { retrieve } };

		const results = await fetchInstanceDetails(
			sdk as never,
			[{ space: "cdf_cdm", externalId: "file-1", name: "Fallback" }],
			"file"
		);

		expect(results).toEqual([
			expect.objectContaining({
				externalId: "file-1",
				name: "Inspection report",
				description: "PDF",
			}),
		]);
		expect(enrichInstancesWithFileCategories).toHaveBeenCalledOnce();
	});

	it("schedules retrieve calls through cdfTaskRunner", async () => {
		const retrieve = vi.fn().mockResolvedValue({ items: [] });
		const sdk = { instances: { retrieve } };
		const schedule = vi.spyOn(cdfTaskRunner, "schedule");

		await fetchInstanceDetails(
			sdk as never,
			[{ space: getInstanceKindView("notification").space, externalId: "n-1" }],
			"notification"
		);

		expect(schedule).toHaveBeenCalled();
		expect(retrieve).toHaveBeenCalledOnce();
	});
});

describe(enrichedToInstanceRef.name, () => {
	it("maps enriched fields back to an instance ref", () => {
		expect(
			enrichedToInstanceRef({
				space: "cdf_cdm",
				externalId: "file-1",
				name: "Report",
				description: "PDF",
				properties: {},
				fileCategory: { name: "Manuals", space: "models", externalId: "cat-1" },
			})
		).toEqual({
			space: "cdf_cdm",
			externalId: "file-1",
			name: "Report",
			description: "PDF",
			fileCategory: { name: "Manuals", space: "models", externalId: "cat-1" },
		});
	});

	it("preserves linkedAssetRefs, sourceCreatedTime, sourceUnit, and path", () => {
		expect(
			enrichedToInstanceRef({
				space: "cdf_cdm",
				externalId: "n-1",
				name: "Leak alarm",
				description: "Seal leak",
				sourceUnit: "bar",
				sourceCreatedTime: "2026-07-01T12:00:00Z",
				path: ["plant", "unit-1"],
				linkedAssetRefs: [{ space: "cdf_cdm", externalId: "eq-1" }],
				properties: {},
			})
		).toEqual({
			space: "cdf_cdm",
			externalId: "n-1",
			name: "Leak alarm",
			description: "Seal leak",
			sourceUnit: "bar",
			sourceCreatedTime: "2026-07-01T12:00:00Z",
			path: ["plant", "unit-1"],
			linkedAssetRefs: [{ space: "cdf_cdm", externalId: "eq-1" }],
		});
	});
});

describe("instanceRetrieveBatchSize from the config", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("retrieves instances in batches of the configured size", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ instanceRetrieveBatchSize: 2 })
		);
		const retrieve = vi.fn().mockResolvedValue({ items: [] });
		const client = createMockCogniteClient({ instances: { retrieve } });
		const refs = ["a", "b", "c"].map((externalId) => ({
			space: "sp",
			externalId,
		}));

		await fetchInstanceDetails(client, refs, "notification");

		expect(retrieve).toHaveBeenCalledTimes(2);
		expect(
			retrieve.mock.calls.map(([request]) => request.items.length)
		).toEqual([2, 1]);
	});
});

describe("viewMappings property resolution", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("resolves name, description, asset links, and timeline dates from viewMappings", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				viewMappings: {
					...base.viewMappings,
					notification: {
						...base.viewMappings.notification,
						nameProperties: ["label"],
						descriptionProperty: "summary",
						timelineDateProperties: ["occurredAt"],
						assetRelations: [
							{
								property: "primaryAsset",
								cardinality: "single",
								refSource: "primaryAsset",
							},
						],
					},
				},
			})
		);
		const retrieve = vi.fn().mockResolvedValue({
			items: [
				{
					space: getInstanceKindView("notification").space,
					externalId: "n-renamed",
					properties: {
						[getInstanceKindView("notification").space]: {
							[notificationViewKey]: {
								label: "Renamed alarm",
								summary: "Renamed summary",
								occurredAt: "2026-08-01T10:00:00Z",
								primaryAsset: { space: "sp", externalId: "asset-99" },
							},
						},
					},
				},
			],
		});
		const client = createMockCogniteClient({ instances: { retrieve } });

		const results = await fetchInstanceDetails(
			client,
			[
				{
					space: getInstanceKindView("notification").space,
					externalId: "n-renamed",
				},
			],
			"notification"
		);

		expect(results).toEqual([
			expect.objectContaining({
				externalId: "n-renamed",
				name: "Renamed alarm",
				description: "Renamed summary",
				sourceCreatedTime: "2026-08-01T10:00:00Z",
				linkedAssetRefs: [{ space: "sp", externalId: "asset-99" }],
			}),
		]);
	});
});
