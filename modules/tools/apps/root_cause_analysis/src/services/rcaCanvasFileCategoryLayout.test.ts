import { describe, expect, it } from "vitest";
import {
	type FileCategoryInfo,
	INCIDENT_ATTACHMENT_FILE_CATEGORY,
} from "@/services/fileCategory";
import {
	buildFileCategoryDisplayRows,
	categoryDisplayLabel,
	categoryGroupKey,
	type FileWithCategory,
	groupFilesByCategoryForFloc,
	isIncidentAttachmentCategoryFile,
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
	});

	describe("isIncidentAttachmentCategoryFile", () => {
		it("returns false when file has no category", () => {
			expect(isIncidentAttachmentCategoryFile(createFile("f1"))).toBe(false);
		});

		it("matches only when both space and externalId match INCIDENT_ATTACHMENT_FILE_CATEGORY", () => {
			expect(
				isIncidentAttachmentCategoryFile(
					createFile("f1", { ...INCIDENT_ATTACHMENT_FILE_CATEGORY })
				)
			).toBe(true);

			expect(
				isIncidentAttachmentCategoryFile(
					createFile("f2", {
						space: "other_space",
						externalId: INCIDENT_ATTACHMENT_FILE_CATEGORY.externalId,
					})
				)
			).toBe(false);

			expect(
				isIncidentAttachmentCategoryFile(
					createFile("f3", {
						space: INCIDENT_ATTACHMENT_FILE_CATEGORY.space,
						externalId: "other-id",
					})
				)
			).toBe(false);
		});
	});

	describe("groupFilesByCategoryForFloc", () => {
		it("splits incident, attachment, categorized, and uncategorized files with deterministic sorting", () => {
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
			const attachmentCat: FileCategoryInfo = {
				space: INCIDENT_ATTACHMENT_FILE_CATEGORY.space,
				externalId: INCIDENT_ATTACHMENT_FILE_CATEGORY.externalId,
				name: "Attachment",
			};

			const files: FileWithCategory[] = [
				createFile("u-b"),
				createFile("u-a"),
				createFile("p-2", pidCat),
				createFile("p-1", pidCat),
				createFile("m-1", manualCat),
				createFile("inc-b", incidentCat),
				createFile("inc-a", incidentCat),
				createFile("att-2", attachmentCat),
				createFile("att-1", attachmentCat),
			];

			const grouped = groupFilesByCategoryForFloc(files);

			expect(grouped.incidentCategoryFiles.map((f) => f.externalId)).toEqual([
				"inc-a",
				"inc-b",
			]);
			expect(
				grouped.incidentAttachmentCategoryFiles.map((f) => f.externalId)
			).toEqual(["att-1", "att-2"]);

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

		it("orders incident row first, then attachment row, then sorted category rows", () => {
			const files: FileWithCategory[] = [
				createFile("u-1"),
				createFile("m-1", {
					space: "sp_cat",
					externalId: "manual",
					name: "Manuals",
				}),
				createFile("att-1", {
					space: INCIDENT_ATTACHMENT_FILE_CATEGORY.space,
					externalId: INCIDENT_ATTACHMENT_FILE_CATEGORY.externalId,
					name: "Attachment",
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
				{ key: "__incident_attachment__", label: "Incident Attachment" },
				{ key: "sp_cat:manual", label: "Manuals" },
				{ key: "__uncategorized__", label: UNCATEGORIZED_LABEL },
			]);
		});

		it("omits incident and attachment rows when no matching files exist", () => {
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
