import { afterEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { EnrichedInstance } from "@/services/fetchInstanceDetails";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import {
	enrichInstancesWithFileCategories,
	extractFileCategoryRef,
	mergeNodeViewProperties,
	normalizeCategoryCode,
} from "./fileCategory";

const mockSchedule = vi.fn((task: () => Promise<unknown>) => task());

// Module-level task runner boundary; no DI parameter on the helper under test
vi.mock("@/shared/utils/semaphore", () => ({
	cdfTaskRunner: {
		schedule: (task: () => Promise<unknown>) => mockSchedule(task),
	},
}));

describe(mergeNodeViewProperties.name, () => {
	it("merges scalar props from nested view blocks", () => {
		const merged = mergeNodeViewProperties({
			cdf_cdm: {
				"CogniteFile/v1": { name: "Manual", mimeType: "application/pdf" },
			},
			custom: {
				"OtherView/v1": { code: 42 },
			},
		});

		expect(merged).toEqual({
			name: "Manual",
			mimeType: "application/pdf",
			code: 42,
		});
	});

	it("returns empty object for missing properties", () => {
		expect(mergeNodeViewProperties(undefined)).toEqual({});
	});
});

describe(extractFileCategoryRef.name, () => {
	it("parses category direct ref from merged node properties", () => {
		const ref = extractFileCategoryRef({
			cdf_cdm: {
				"CogniteFile/v1": {
					category: { space: "cat-space", externalId: "drawings" },
				},
			},
		});

		expect(ref).toEqual({ space: "cat-space", externalId: "drawings" });
	});
});

describe(normalizeCategoryCode.name, () => {
	it("normalizes supported scalar codes", () => {
		expect(normalizeCategoryCode("  A1 ")).toBe("A1");
		expect(normalizeCategoryCode(7)).toBe("7");
		expect(normalizeCategoryCode(1.5)).toBe("1.5");
	});

	it("returns undefined for empty or boolean values", () => {
		expect(normalizeCategoryCode("")).toBeUndefined();
		expect(normalizeCategoryCode("   ")).toBeUndefined();
		expect(normalizeCategoryCode(true)).toBeUndefined();
		expect(normalizeCategoryCode(null)).toBeUndefined();
		expect(normalizeCategoryCode({})).toBeUndefined();
	});
});

describe(enrichInstancesWithFileCategories.name, () => {
	it("returns instances unchanged when no category refs are provided", async () => {
		const instances: EnrichedInstance[] = [
			{ space: "sp", externalId: "file-1", properties: {} },
		];

		const result = await enrichInstancesWithFileCategories(
			createMockCogniteClient(),
			instances,
			new Map()
		);

		expect(result).toBe(instances);
		expect(mockSchedule).not.toHaveBeenCalled();
	});

	it("attaches resolved category metadata to matching files", async () => {
		const client = createMockCogniteClient({
			instances: {
				retrieve: vi.fn().mockResolvedValue({
					items: [
						{
							space: "cat-space",
							externalId: "drawings",
							properties: {
								cdf_cdm: {
									"CogniteFileCategory/v1": {
										code: "DRW",
										name: " Drawings ",
									},
								},
							},
						},
					],
				}),
			},
		});

		const instances: EnrichedInstance[] = [
			{ space: "sp", externalId: "file-1", properties: {} },
		];
		const categoryRefByInstanceKey = new Map([
			["sp:file-1", { space: "cat-space", externalId: "drawings" }],
		]);

		const result = await enrichInstancesWithFileCategories(
			client,
			instances,
			categoryRefByInstanceKey
		);

		expect(result[0]?.fileCategory).toEqual({
			space: "cat-space",
			externalId: "drawings",
			code: "DRW",
			name: "Drawings",
		});
	});

	describe("batching and partial category metadata", () => {
		afterEach(() => installAppConfig(createMockAppConfig()));

		it("batches category lookups by instanceRetrieveBatchSize and handles unmapped files or missing category nodes", async () => {
			installAppConfig(
				createMockAppConfigWithLimits({ instanceRetrieveBatchSize: 1 })
			);
			const retrieve = vi
				.fn()
				.mockResolvedValueOnce({
					items: [{ space: "cat-space", externalId: "cat-1" }],
				})
				.mockResolvedValueOnce({ items: [] });
			const client = createMockCogniteClient({ instances: { retrieve } });

			const instances: EnrichedInstance[] = [
				{ space: "sp", externalId: "file-1", properties: {} },
				{ space: "sp", externalId: "file-2", properties: {} },
				{ space: "sp", externalId: "file-unmapped", properties: {} },
			];
			const categoryRefs = new Map([
				["sp:file-1", { space: "cat-space", externalId: "cat-1" }],
				["sp:file-2", { space: "cat-space", externalId: "cat-2" }],
			]);

			const result = await enrichInstancesWithFileCategories(
				client,
				instances,
				categoryRefs
			);

			expect(retrieve).toHaveBeenCalledTimes(2);
			expect(result[0]?.fileCategory).toEqual({
				space: "cat-space",
				externalId: "cat-1",
			});
			expect(result[1]?.fileCategory).toEqual({
				space: "cat-space",
				externalId: "cat-2",
			});
			expect(result[2]?.fileCategory).toBeUndefined();
		});
	});
});
