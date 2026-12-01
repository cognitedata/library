/**
 * File category grouping for FLOC resource rows on the RCA canvas.
 */

import {
  INCIDENT_ATTACHMENT_FILE_CATEGORY,
  type FileCategoryInfo,
} from '@/services/fileCategory';
import { catalogInstanceKey } from '@/services/rcaDataCatalog';

/** Minimal shape for file category grouping (canvas catalog refs and enriched files). */
export interface FileWithCategory {
  space: string;
  externalId: string;
  fileCategory?: FileCategoryInfo;
}

export const INCIDENT_CATEGORY_NAME_PATTERN = /\bincident\b/i;

/** Extend when customer incident file category codes are known. */
export const INCIDENT_CATEGORY_CODES: readonly string[] = [];

export const UNCATEGORIZED_LABEL = 'Uncategorized';

export interface FileCategoryRow<T extends FileWithCategory = FileWithCategory> {
  key: string;
  label: string;
  files: T[];
}

export interface GroupedFlocFiles<T extends FileWithCategory = FileWithCategory> {
  incidentCategoryFiles: T[];
  incidentAttachmentCategoryFiles: T[];
  categoryRows: FileCategoryRow<T>[];
}

export interface FileCategoryDisplayRow<T extends FileWithCategory = FileWithCategory> {
  key: string;
  label: string;
  files: T[];
}

export function categoryDisplayLabel(
  fileCategory?: FileCategoryInfo,
): string {
  if (!fileCategory) return UNCATEGORIZED_LABEL;
  if (fileCategory.name?.trim()) return fileCategory.name.trim();
  if (fileCategory.code?.trim()) return fileCategory.code.trim();
  return fileCategory.externalId;
}

export function categoryGroupKey(fileCategory?: FileCategoryInfo): string {
  if (!fileCategory) return '__uncategorized__';
  return catalogInstanceKey(fileCategory.space, fileCategory.externalId);
}

export function isIncidentCategoryFile(
  file: FileWithCategory,
): boolean {
  const category = file.fileCategory;
  if (!category) return false;

  const name = category.name?.trim();
  if (name && INCIDENT_CATEGORY_NAME_PATTERN.test(name)) {
    return true;
  }

  const code = category.code?.trim();
  if (code && INCIDENT_CATEGORY_CODES.includes(code)) {
    return true;
  }

  return false;
}

export function isIncidentAttachmentCategoryFile(
  file: FileWithCategory,
): boolean {
  const category = file.fileCategory;
  if (!category) return false;
  return (
    category.space === INCIDENT_ATTACHMENT_FILE_CATEGORY.space &&
    category.externalId === INCIDENT_ATTACHMENT_FILE_CATEGORY.externalId
  );
}

/** Ordered category sections for list UIs (incident bucket first). */
export function buildFileCategoryDisplayRows<T extends FileWithCategory>(
  files: T[],
): FileCategoryDisplayRow<T>[] {
  const { incidentCategoryFiles, incidentAttachmentCategoryFiles, categoryRows } =
    groupFilesByCategoryForFloc(files);

  const rows: FileCategoryDisplayRow<T>[] = [];

  if (incidentCategoryFiles.length > 0) {
    rows.push({
      key: '__incident__',
      label: categoryDisplayLabel(incidentCategoryFiles[0]?.fileCategory),
      files: incidentCategoryFiles,
    });
  }

  if (incidentAttachmentCategoryFiles.length > 0) {
    rows.push({
      key: '__incident_attachment__',
      label: INCIDENT_ATTACHMENT_FILE_CATEGORY.name ?? 'Incident Attachment',
      files: incidentAttachmentCategoryFiles,
    });
  }

  rows.push(...categoryRows);
  return rows;
}

/** Split FLOC files into incident row vs category-grouped rows. */
export function groupFilesByCategoryForFloc<T extends FileWithCategory>(
  files: T[],
): GroupedFlocFiles<T> {
  const incidentCategoryFiles: T[] = [];
  const incidentAttachmentCategoryFiles: T[] = [];
  const byCategory = new Map<string, FileCategoryRow<T>>();

  for (const file of files) {
    if (isIncidentCategoryFile(file)) {
      incidentCategoryFiles.push(file);
      continue;
    }
    if (isIncidentAttachmentCategoryFile(file)) {
      incidentAttachmentCategoryFiles.push(file);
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

  incidentCategoryFiles.sort((a, b) => a.externalId.localeCompare(b.externalId));
  incidentAttachmentCategoryFiles.sort((a, b) =>
    a.externalId.localeCompare(b.externalId),
  );

  const categoryRows = [...byCategory.values()].sort((a, b) => {
    const aUncat = a.key === '__uncategorized__';
    const bUncat = b.key === '__uncategorized__';
    if (aUncat && !bUncat) return 1;
    if (!aUncat && bUncat) return -1;
    return a.label.localeCompare(b.label);
  });

  for (const row of categoryRows) {
    row.files.sort((a, b) => a.externalId.localeCompare(b.externalId));
  }

  return { incidentCategoryFiles, incidentAttachmentCategoryFiles, categoryRows };
}
