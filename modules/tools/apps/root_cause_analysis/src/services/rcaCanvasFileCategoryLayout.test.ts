import { afterEach, describe, expect, it } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { FileCategoryInfo } from "@/services/fileCategory";
import {
	buildFileCategoryDisplayRows,
	categoryDisplayLabel,
	categoryGroupKey,
	type FileWithCategory,
	groupFilesByCategoryForFloc,
	isIncidentCategoryFile,
	UNCATEGORIZED_LABEL,
} from "@/services/rcaCanvasFileCategoryLayout";

describe("rcaCanvasFileCategoryLayout", () => {
	describe("categoryDisplayLabel", () => {
		it("returns UNCATEGORIZED_LABEL when fileCategory is undefined", () => {
			expect(categoryDisplayLabel(undefined)).toBe(UNCATEGORIZED_LABEL);
		});

		it("prefers trimmed name, then trimmed code, then externalId", () => {
			expect(
				categoryDisplayLabel({
					space: "sp",
					externalId: "ext-1",
					code: "C1",
					name: "  P&ID Drawings  ",
				})
			).toBe("P&ID Drawings");

			expect(
				categoryDisplayLabel({
					space: "sp",
					externalId: "ext-1",
					code: "  DOC-42 ",
					name: "   ",
				})
			).toBe("DOC-42");

			expect(
				categoryDisplayLabel({
					space: "sp",
					externalId: "ext-1",
					code: " ",
				})
			).toBe("ext-1");
		});
	});

	describe("categoryGroupKey", () => {
		it("returns __uncategorized__ when fileCategory is undefined", () => {
			expect(categoryGroupKey(undefined)).toBe("__uncategorized__");
		});

		it("returns space:externalId key for a defined category", () => {
			expect(categoryGroupKey({ space: "sp_cat", externalId: "cat-1" })).toBe(
				"sp_cat:cat-1"
			);
		});
	});

	describe("isIncidentCategoryFile", () => {
		it("returns false when file has no category", () => {
			expect(isIncidentCategoryFile(createFile("f1"))).toBe(false);
		});

		it("matches case-insensitive word boundary 'incident' in category name", () => {
			expect(
				isIncidentCategoryFile(
					createFile("f1", {
						space: "sp",
						externalId: "c1",
						name: "Incident Reports",
					})
				)
			).toBe(true);

			expect(
				isIncidentCategoryFile(
					createFile("f2", {
						space: "sp",
						externalId: "c2",
						name: "Coincidence Notes",
					})
				)
			).toBe(false);
		});

		describe("conventions from config", () => {
			afterEach(() => installAppConfig(createMockAppConfig()));

			it("matches incident files using incidentFileCategoryCodes and incidentFileCategoryNamePattern from config", () => {
				const base = createMockAppConfig();
				installAppConfig(
					createMockAppConfig({
						conventions: {
							...base.conventions,
							incidentFileCategoryCodes: ["HAZ-99"],
							incidentFileCategoryNamePattern: "\\baccident\\b",
						},
					})
				);

				expect(
					isIncidentCategoryFile(
						createFile("f-code", {
							space: "sp",
							externalId: "c-code",
							code: "HAZ-99",
							name: "Safety Log",
						})
					)
				).toBe(true);
				expect(
					isIncidentCategoryFile(
						createFile("f-name", {
							space: "sp",
							externalId: "c-name",
							name: "Accident Report",
						})
					)
				).toBe(true);
				expect(
					isIncidentCategoryFile(
						createFile("f-old", {
							space: "sp",
							externalId: "c-old",
							name: "Incident Reports",
						})
					)
				).toBe(false);
			});
		});
	});

	describe("groupFilesByCategoryForFloc", () => {
		it("splits incident, categorized, and uncategorized files with deterministic sorting", () => {
			const pidCat: FileCategoryInfo = {
				space: "sp_cat",
				externalId: "pid",
				name: "P&ID",
			};
			const manualCat: FileCategoryInfo = {
				space: "sp_cat",
				externalId: "manual",
				name: "Manuals",
			};
			const incidentCat: FileCategoryInfo = {
				space: "sp_cat",
				externalId: "inc",
				name: "Incident Report",
			};

			const files: FileWithCategory[] = [
				createFile("u-b"),
				createFile("u-a"),
				createFile("p-2", pidCat),
				createFile("p-1", pidCat),
				createFile("m-1", manualCat),
				createFile("inc-b", incidentCat),
				createFile("inc-a", incidentCat),
			];

			const grouped = groupFilesByCategoryForFloc(files);

			expect(grouped.incidentCategoryFiles.map((f) => f.externalId)).toEqual([
				"inc-a",
				"inc-b",
			]);

			// Category rows sorted alphabetically by label, with Uncategorized last
			expect(grouped.categoryRows.map((r) => r.label)).toEqual([
				"Manuals",
				"P&ID",
				UNCATEGORIZED_LABEL,
			]);
			expect(grouped.categoryRows[1].files.map((f) => f.externalId)).toEqual([
				"p-1",
				"p-2",
			]);
			expect(grouped.categoryRows[2].files.map((f) => f.externalId)).toEqual([
				"u-a",
				"u-b",
			]);
		});
	});

	describe("buildFileCategoryDisplayRows", () => {
		it("returns an empty array for empty input", () => {
			expect(buildFileCategoryDisplayRows([])).toEqual([]);
		});

		it("orders incident row first, then sorted category rows", () => {
			const files: FileWithCategory[] = [
				createFile("u-1"),
				createFile("m-1", {
					space: "sp_cat",
					externalId: "manual",
					name: "Manuals",
				}),
				createFile("inc-1", {
					space: "sp_cat",
					externalId: "inc",
					name: "Incident Log",
				}),
			];

			const rows = buildFileCategoryDisplayRows(files);

			expect(rows.map((r) => ({ key: r.key, label: r.label }))).toEqual([
				{ key: "__incident__", label: "Incident Log" },
				{ key: "sp_cat:manual", label: "Manuals" },
				{ key: "__uncategorized__", label: UNCATEGORIZED_LABEL },
			]);
		});

		it("omits incident row when no matching files exist", () => {
			const rows = buildFileCategoryDisplayRows([createFile("u-1")]);

			expect(rows).toHaveLength(1);
			expect(rows[0].key).toBe("__uncategorized__");
		});
	});
});

function createFile(
	externalId: string,
	fileCategory?: FileCategoryInfo
): FileWithCategory {
	return {
		space: "sp_files",
		externalId,
		fileCategory,
	};
}
