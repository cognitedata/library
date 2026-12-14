/**
 * Type definitions for Cognite Core Data Model instances
 *
 * These types represent the properties available in the CDM views.
 * They are compatible with the legacy SDK types but use the DM structure.
 */

/**
 * Base properties shared by all CDM instances
 */
export interface CogniteDescribable {
  name?: string;
  description?: string;
  tags?: string[];
  aliases?: string[];
}

/**
 * Properties for tracking data origin
 */
export interface CogniteSourceable {
  sourceId?: string;
  sourceContext?: string;
  source?: string;
  sourceCreatedTime?: string;
  sourceUpdatedTime?: string;
}

/**
 * CogniteAsset instance from CDM
 */
export interface CogniteAssetInstance extends CogniteDescribable, CogniteSourceable {
  [key: string]: unknown; // Index signature for dynamic properties
  externalId: string;
  space: string;
  // Asset-specific properties
  parent?: {
    externalId: string;
    space: string;
  };
  root?: {
    externalId: string;
    space: string;
  };
  assetClass?: string;
  type?: string;
  // For legacy compatibility
  id?: number;
}

/**
 * CogniteTimeSeries instance from CDM
 */
export interface CogniteTimeSeriesInstance extends CogniteDescribable, CogniteSourceable {
  [key: string]: unknown; // Index signature for dynamic properties
  externalId: string;
  space: string;
  // TimeSeries-specific properties
  isStep?: boolean;
  type?: string;
  unit?: string;
  unitExternalId?: string;
  assetId?: number;
  // For legacy compatibility
  id?: number;
}

/**
 * CogniteFile instance from CDM
 */
export interface CogniteFileInstance extends CogniteDescribable, CogniteSourceable {
  [key: string]: unknown; // Index signature for dynamic properties
  externalId: string;
  space: string;
  // File-specific properties
  mimeType?: string;
  category?: string | { externalId?: string; space?: string; name?: string };
  // CDM returns 'assets' as direct relations (array of {space, externalId})
  assets?: Array<{ space: string; externalId: string }>;
  // Legacy compatibility - numeric asset IDs (not returned by CDM)
  assetIds?: number[];
  uploadedTime?: string;
  isUploaded?: boolean;
  // Reference to the actual file in Files API
  sourceId?: string; // externalId of the file in Files API
  uploadId?: string; // Alternative property name
  // For legacy compatibility - this is the internal Files API ID
  id?: number;
}

/** Display label for CogniteFile.category (string or direct-relation object). */
export function formatCdmFileCategory(category: unknown): string | undefined {
  if (category == null) return undefined;
  if (typeof category === "string") {
    const trimmed = category.trim();
    return trimmed || undefined;
  }
  if (typeof category === "object") {
    const record = category as Record<string, unknown>;
    if (typeof record.name === "string" && record.name.trim()) return record.name.trim();
    if (typeof record.externalId === "string" && record.externalId.trim()) {
      return record.externalId.trim();
    }
  }
  return undefined;
}

/** True when a CDM file or legacy FileInfo is a PDF (mime type or `.pdf` name). */
export function isPdfFile(candidate: {
  mimeType?: string;
  name?: string;
  externalId?: string;
}): boolean {
  const mime = candidate.mimeType?.toLowerCase() ?? "";
  if (mime.includes("pdf")) {
    return true;
  }
  const name = (candidate.name || candidate.externalId || "").toLowerCase();
  return name.endsWith(".pdf");
}
