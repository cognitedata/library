/**
 * File category grouping for FLOC resource rows on the RCA canvas.
 */

import { resolveAppConfig } from "@/app-config/load";
import type { FileCategoryInfo } from "@/services/fileCategory";
import { catalogInstanceKey } from "@/services/rcaDataCatalog";

/** Minimal shape for file category grouping (canvas catalog refs and enriched files). */
export interface FileWithCategory {
	space: string;
	externalId: string;
	fileCategory?: FileCategoryInfo;
}

export const UNCATEGORIZED_LABEL = "Uncategorized";

interface FileCategoryRow<T extends FileWithCategory = FileWithCategory> {
	key: string;
	label: string;
	files: T[];
}

export interface GroupedFlocFiles<
	T extends FileWithCategory = FileWithCategory,
> {
	incidentCategoryFiles: T[];
	categoryRows: FileCategoryRow<T>[];
}

export interface FileCategoryDisplayRow<
	T extends FileWithCategory = FileWithCategory,
> {
	key: string;
	label: string;
	files: T[];
}

export function categoryDisplayLabel(fileCategory?: FileCategoryInfo): string {
	if (!fileCategory) return UNCATEGORIZED_LABEL;
	if (fileCategory.name?.trim()) return fileCategory.name.trim();
	if (fileCategory.code?.trim()) return fileCategory.code.trim();
	return fileCategory.externalId;
}

export function categoryGroupKey(fileCategory?: FileCategoryInfo): string {
	if (!fileCategory) return "__uncategorized__";
	return catalogInstanceKey(fileCategory.space, fileCategory.externalId);
}

export function isIncidentCategoryFile(file: FileWithCategory): boolean {
	const category = file.fileCategory;
	if (!category) return false;

	const { incidentFileCategoryCodes, incidentFileCategoryNamePattern } =
		resolveAppConfig().conventions;

	const name = category.name?.trim();
	if (name && incidentFileCategoryNamePattern) {
		const pattern = new RegExp(incidentFileCategoryNamePattern, "i");
		if (pattern.test(name)) {
			return true;
		}
	}

	const code = category.code?.trim();
	if (code && incidentFileCategoryCodes.includes(code)) {
		return true;
	}

	return false;
}

/** Ordered category sections for list UIs (incident bucket first). */
export function buildFileCategoryDisplayRows<T extends FileWithCategory>(
	files: T[]
): FileCategoryDisplayRow<T>[] {
	const { incidentCategoryFiles, categoryRows } =
		groupFilesByCategoryForFloc(files);

	const rows: FileCategoryDisplayRow<T>[] = [];

	if (incidentCategoryFiles.length > 0) {
		rows.push({
			key: "__incident__",
			label: categoryDisplayLabel(incidentCategoryFiles[0]?.fileCategory),
			files: incidentCategoryFiles,
		});
	}

	rows.push(...categoryRows);
	return rows;
}

/** Split FLOC files into incident row vs category-grouped rows. */
export function groupFilesByCategoryForFloc<T extends FileWithCategory>(
	files: T[]
): GroupedFlocFiles<T> {
	const incidentCategoryFiles: T[] = [];
	const byCategory = new Map<string, FileCategoryRow<T>>();

	for (const file of files) {
		if (isIncidentCategoryFile(file)) {
			incidentCategoryFiles.push(file);
			continue;
		}

		const key = categoryGroupKey(file.fileCategory);
		const label = categoryDisplayLabel(file.fileCategory);
		const existing = byCategory.get(key);
		if (existing) {
			existing.files.push(file);
		} else {
			byCategory.set(key, { key, label, files: [file] });
		}
	}

	incidentCategoryFiles.sort((a, b) =>
		a.externalId.localeCompare(b.externalId)
	);

	const categoryRows = [...byCategory.values()].sort((a, b) => {
		const aUncat = a.key === "__uncategorized__";
		const bUncat = b.key === "__uncategorized__";
		if (aUncat && !bUncat) return 1;
		if (!aUncat && bUncat) return -1;
		return a.label.localeCompare(b.label);
	});

	for (const row of categoryRows) {
		row.files.sort((a, b) => a.externalId.localeCompare(b.externalId));
	}

	return {
		incidentCategoryFiles,
		categoryRows,
	};
}
