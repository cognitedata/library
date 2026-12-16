/**
 * Helper functions for working with Cognite Core Data Model instances
 *
 * These functions provide utilities for:
 * - Searching and retrieving CDM instances
 * - Converting between legacy SDK types and CDM instances
 * - Building queries and filters for the DM API
 */

import { createLogger } from "@/utils/logger";
import type { Asset, CogniteClient, FileInfo, IdEither, Timeseries } from "@cognite/sdk";
import type {
  CogniteAssetInstance,
  CogniteFileInstance,
  CogniteTimeSeriesInstance,
} from "./cdm-types";
import { formatCdmFileCategory } from "./cdm-types";
import {
  getCdmSpace,
  getCogniteAssetView,
  getCogniteFileView,
  getCogniteTimeSeriesView,
} from "./cdm-views";
import { withDmsLeafRetry } from "./dms-concurrency";
import {
  type FetchInstancesOptions,
  type ViewReference,
  extractInstanceProps,
  mergeAllNodeViewProps,
} from "./index";
import { assertCDFNode } from "./type-guards";

const log = createLogger("cdm-helpers");

function preferAssetInstanceSpace(
  current: string | undefined,
  candidate: string,
  viewSpace: string
): string {
  if (!current) return candidate;
  if (current === viewSpace && candidate !== viewSpace) return candidate;
  return current;
}

async function resolveAssetInstanceSpaceViaViewList(
  sdk: CogniteClient,
  externalId: string,
  view: ViewReference
): Promise<string | undefined> {
  const resolved = await resolveAssetInstanceSpacesViaViewList(sdk, [externalId], view);
  return resolved.get(externalId);
}

/** Batch-resolve custom asset view instance spaces — one list call per chunk. */
export async function resolveAssetInstanceSpacesViaViewList(
  sdk: CogniteClient,
  externalIds: string[],
  view: ViewReference
): Promise<Map<string, string>> {
  const result = new Map<string, string>();
  const unique = [...new Set(externalIds.filter(Boolean))];
  if (unique.length === 0) return result;

  const chunkSize = 100;
  for (let offset = 0; offset < unique.length; offset += chunkSize) {
    const chunk = unique.slice(offset, offset + chunkSize);
    try {
      const response = await withDmsLeafRetry(
        `resolve asset instance spaces (${chunk.length})`,
        () =>
          sdk.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view",
                  space: view.space,
                  externalId: view.externalId,
                  version: view.version,
                },
              },
            ],
            filter: {
              in: {
                property: ["node", "externalId"],
                values: chunk,
              },
            },
            limit: chunk.length,
          })
      );
      for (const item of response.items ?? []) {
        const extId = (item as { externalId?: string }).externalId;
        const space = (item as { space?: string }).space;
        if (!extId || !space) continue;
        const prev = result.get(extId);
        result.set(extId, preferAssetInstanceSpace(prev, space, view.space));
      }
    } catch (error) {
      log.warn("[resolveAssetInstanceSpacesViaViewList] Failed", {
        chunkSize: chunk.length,
        error,
      });
    }
  }
  return result;
}

/**
 * Resolve asset instance spaces by trying multiple candidate views in order.
 * Stops resolving each externalId once a view returns a space (first match wins).
 */
export async function resolveAssetInstanceSpacesAcrossCandidateViews(
  sdk: CogniteClient,
  externalIds: string[],
  candidateViews: ViewReference[]
): Promise<Map<string, string>> {
  const result = new Map<string, string>();
  let remaining = [...new Set(externalIds.filter(Boolean))];
  if (remaining.length === 0 || candidateViews.length === 0) return result;

  for (const view of candidateViews) {
    if (remaining.length === 0) break;
    const resolved = await resolveAssetInstanceSpacesViaViewList(sdk, remaining, view);
    for (const [extId, space] of resolved) {
      if (!result.has(extId)) {
        result.set(extId, space);
      }
    }
    remaining = remaining.filter((id) => !result.has(id));
  }
  return result;
}

// ============================================================================
// Search Functions
// ============================================================================

/**
 * Search for assets using the CDM
 *
 * @example
 * ```typescript
 * const assets = await searchAssets(sdk, 'pump');
 * ```
 */
export async function searchAssets(
  sdk: CogniteClient,
  query: string,
  options: Partial<FetchInstancesOptions> = {},
  viewOverride?: Partial<ViewReference>
): Promise<CogniteAssetInstance[]> {
  const view = { ...getCogniteAssetView(), ...viewOverride };
  try {
    // Use instances.search for text search
    const response = await sdk.instances.search({
      view: {
        type: "view",
        space: view.space,
        externalId: view.externalId,
        version: view.version,
      },
      query,
      limit: options.limit || 100,
      instanceType: "node",
    });

    return (response.items || []).map((node) =>
      extractInstanceProps<CogniteAssetInstance>(assertCDFNode(node), view)
    );
  } catch (error) {
    log.error("Error searching assets:", error);
    throw error;
  }
}

/**
 * Search for time series using the CDM
 *
 * @example
 * ```typescript
 * const timeseries = await searchTimeSeries(sdk, 'temperature');
 * ```
 */
export async function searchTimeSeries(
  sdk: CogniteClient,
  query: string,
  options: Partial<FetchInstancesOptions> = {},
  viewOverride?: Partial<ViewReference>
): Promise<CogniteTimeSeriesInstance[]> {
  const view = { ...getCogniteTimeSeriesView(), ...viewOverride };
  try {
    const response = await sdk.instances.search({
      view: {
        type: "view",
        space: view.space,
        externalId: view.externalId,
        version: view.version,
      },
      query,
      limit: options.limit || 100,
      instanceType: "node",
    });

    return (response.items || []).map((node) =>
      extractInstanceProps<CogniteTimeSeriesInstance>(assertCDFNode(node), view)
    );
  } catch (error) {
    log.error("Error searching time series:", error);
    throw error;
  }
}

/**
 * Search for files using the CDM
 *
 * @example
 * ```typescript
 * const files = await searchFiles(sdk, 'diagram');
 * ```
 */
export async function searchFiles(
  sdk: CogniteClient,
  query: string,
  options: Partial<FetchInstancesOptions> = {},
  viewOverride?: Partial<ViewReference>
): Promise<CogniteFileInstance[]> {
  const view = { ...getCogniteFileView(), ...viewOverride };
  try {
    const response = await sdk.instances.search({
      view: {
        type: "view",
        space: view.space,
        externalId: view.externalId,
        version: view.version,
      },
      query,
      limit: options.limit || 100,
      instanceType: "node",
    });

    return (response.items || []).map((node) =>
      extractInstanceProps<CogniteFileInstance>(assertCDFNode(node), view)
    );
  } catch (error) {
    log.error("Error searching files:", error);
    throw error;
  }
}

// ============================================================================
// Retrieve Functions
// ============================================================================

/**
 * Retrieve assets by external IDs using the CDM
 *
 * @example
 * ```typescript
 * const assets = await retrieveAssets(sdk, ['asset-1', 'asset-2']);
 * ```
 */
export async function retrieveAssets(
  sdk: CogniteClient,
  externalIds: string[],
  space?: string, // Optional: Use a specific instance space if known
  viewOverride?: Partial<ViewReference>
): Promise<CogniteAssetInstance[]> {
  if (externalIds.length === 0) return [];

  const view = { ...getCogniteAssetView(), ...viewOverride };
  const chunkSize = 1000;

  // IMPORTANT: The view is always in cdf_cdm space (global CDM view)
  // but the instances can be in different spaces
  // If a space is provided, ONLY try that space (don't fall back to hardcoded spaces)
  // If no space is provided, only try cdf_cdm (global space that exists in all environments)
  const spacesToTry = space ? [space] : [getCdmSpace()];
  const allResults: CogniteAssetInstance[] = [];

  for (const instanceSpace of spacesToTry) {
    try {
      for (let i = 0; i < externalIds.length; i += chunkSize) {
        const chunk = externalIds.slice(i, i + chunkSize);
        if (chunk.length === 0) continue;

        const response = await withDmsLeafRetry(`retrieve assets chunk (${instanceSpace})`, () =>
          sdk.instances.retrieve({
            sources: [
              {
                source: {
                  type: "view",
                  space: view.space,
                  externalId: view.externalId,
                  version: view.version,
                },
              },
            ],
            items: chunk.map((externalId) => ({
              externalId,
              space: instanceSpace, // This is where the instance is stored
              instanceType: "node" as const,
            })),
          })
        );

        const results = (response.items || []).map(
          (node) => mergeAllNodeViewProps(assertCDFNode(node), view) as CogniteAssetInstance
        );

        allResults.push(...results);

        if (allResults.length === externalIds.length) {
          break;
        }
      }

      // If we found all assets, no need to try other spaces
      if (allResults.length === externalIds.length) {
        break;
      }
    } catch (error) {
      log.warn(`[retrieveAssets] Failed to retrieve from instance space ${instanceSpace}:`, error);
      // If a specific space was provided and it failed, log a clear error
      if (space) {
        log.error(
          `[retrieveAssets] Asset(s) not found in specified space '${space}'. This may indicate the space doesn't exist in this environment or the asset has been moved.`
        );
      }
      // Continue to try the next space (only relevant when no space was provided)
    }
  }

  return allResults;
}

/**
 * Retrieve time series by external IDs using the CDM
 *
 * @example
 * ```typescript
 * const timeseries = await retrieveTimeSeries(sdk, ['ts-1', 'ts-2']);
 * ```
 */
export async function retrieveTimeSeries(
  sdk: CogniteClient,
  externalIds: string[],
  space?: string, // Optional: Use a specific instance space if known
  viewOverride?: Partial<ViewReference>,
  /** Called with the error when a read fails (the result is then partial); never changes the result. */
  onError?: (error: unknown) => void
): Promise<CogniteTimeSeriesInstance[]> {
  if (externalIds.length === 0) return [];

  const view = { ...getCogniteTimeSeriesView(), ...viewOverride };
  const chunkSize = 1000;

  // IMPORTANT: The view is always in cdf_cdm space (global CDM view)
  // but the instances can be in different spaces
  // If a space is provided, ONLY try that space (don't fall back to hardcoded spaces)
  // If no space is provided, only try cdf_cdm (global space that exists in all environments)
  const spacesToTry = space ? [space] : [getCdmSpace()];
  const allResults: CogniteTimeSeriesInstance[] = [];

  for (const instanceSpace of spacesToTry) {
    try {
      for (let i = 0; i < externalIds.length; i += chunkSize) {
        const chunk = externalIds.slice(i, i + chunkSize);
        if (chunk.length === 0) continue;

        const response = await withDmsLeafRetry(
          `retrieve timeseries chunk (${instanceSpace})`,
          () =>
            sdk.instances.retrieve({
              sources: [
                {
                  source: {
                    type: "view",
                    space: view.space,
                    externalId: view.externalId,
                    version: view.version,
                  },
                },
              ],
              items: chunk.map((externalId) => ({
                externalId,
                space: instanceSpace, // This is where the instance is stored
                instanceType: "node" as const,
              })),
            })
        );

        const results = (response.items || []).map((node) =>
          extractInstanceProps<CogniteTimeSeriesInstance>(assertCDFNode(node), view)
        );

        allResults.push(...results);

        if (allResults.length === externalIds.length) {
          break;
        }
      }

      // If we found all time series, no need to try other spaces
      if (allResults.length === externalIds.length) {
        break;
      }
    } catch (error) {
      onError?.(error);
      log.warn(
        `[retrieveTimeSeries] Failed to retrieve from instance space ${instanceSpace}:`,
        error
      );
      // If a specific space was provided and it failed, log a clear error
      if (space) {
        log.error(
          `[retrieveTimeSeries] Timeseries not found in specified space '${space}'. This may indicate the space doesn't exist in this environment or the timeseries has been moved.`
        );
      }
      // Continue to try the next space (only relevant when no space was provided)
    }
  }

  return allResults;
}

/**
 * Retrieve a single asset by external ID (DMS `instances.retrieve`, not classic `/assets/byids`).
 *
 * When `instanceSpace` is set, resolves that space with the merged view only.
 * When omitted: tries **cdf_cdm** CogniteAsset first, then **`view.space`** with the merged view
 * (custom asset views typically store instances in `view.space`).
 */
export async function retrieveAsset(
  sdk: CogniteClient,
  externalId: string,
  instanceSpace?: string,
  viewOverride?: Partial<ViewReference>
): Promise<CogniteAssetInstance | undefined> {
  const view = { ...getCogniteAssetView(), ...viewOverride };
  const trimmed = instanceSpace?.trim();
  if (trimmed) {
    const results = await retrieveAssets(sdk, [externalId], trimmed, view);
    if (results[0]) return results[0];
    const resolvedSpace = await resolveAssetInstanceSpaceViaViewList(sdk, externalId, view);
    if (resolvedSpace && resolvedSpace !== trimmed) {
      const retry = await retrieveAssets(sdk, [externalId], resolvedSpace, view);
      if (retry[0]) return retry[0];
    }
    return undefined;
  }
  let results = await retrieveAssets(sdk, [externalId]);
  if (results[0]) return results[0];
  const isDefaultCdmView =
    view.space === getCogniteAssetView().space &&
    view.externalId === getCogniteAssetView().externalId &&
    view.version === getCogniteAssetView().version;
  if (isDefaultCdmView) {
    return undefined;
  }
  results = await retrieveAssets(sdk, [externalId], view.space, view);
  return results[0];
}

/** Options for {@link retrieveTimeSeries_single} — use app-configured view + instance space for DMS-native TS (e.g. a site's own time series view). */
export type RetrieveTimeSeriesSingleOptions = {
  /** DMS space of the time series node; when set, resolves with this space + `view` only. */
  instanceSpace?: string;
  /** View triplet for `instances.retrieve` `sources` (defaults to CogniteTimeSeries @ cdf_cdm). */
  view?: Partial<ViewReference>;
};

/**
 * Retrieve a single time series by external ID (DMS `instances.retrieve`, not classic `/timeseries/byids`).
 *
 * Without `instanceSpace`: tries **cdf_cdm** instances first, then **`view.space`** with the merged view
 * (covers standard CDM plus custom time series views when instances live in `view.space`).
 */
export async function retrieveTimeSeries_single(
  sdk: CogniteClient,
  externalId: string,
  options?: RetrieveTimeSeriesSingleOptions
): Promise<CogniteTimeSeriesInstance | undefined> {
  const view = { ...getCogniteTimeSeriesView(), ...options?.view };
  const trimmedSpace = options?.instanceSpace?.trim();
  if (trimmedSpace) {
    const rows = await retrieveTimeSeries(sdk, [externalId], trimmedSpace, view);
    return rows[0];
  }
  let rows = await retrieveTimeSeries(sdk, [externalId]);
  if (rows[0]) return rows[0];
  const isDefaultCdmView =
    view.space === getCogniteTimeSeriesView().space &&
    view.externalId === getCogniteTimeSeriesView().externalId &&
    view.version === getCogniteTimeSeriesView().version;
  if (isDefaultCdmView) {
    return undefined;
  }
  rows = await retrieveTimeSeries(sdk, [externalId], view.space, view);
  return rows[0];
}

/**
 * Retrieve files by external IDs using the CDM
 *
 * @example
 * ```typescript
 * const files = await retrieveFiles(sdk, ['file-1.pdf', 'file-2.pdf']);
 * ```
 */
export async function retrieveFiles(
  sdk: CogniteClient,
  externalIds: string[],
  options?: { viewOverride?: Partial<ViewReference>; instanceSpace?: string }
): Promise<CogniteFileInstance[]> {
  if (!externalIds || externalIds.length === 0) {
    return [];
  }

  const view: ViewReference = { ...getCogniteFileView(), ...options?.viewOverride };
  const instanceSpace = options?.instanceSpace?.trim() || view.space;

  try {
    const chunkSize = 1000;
    const allResults: CogniteFileInstance[] = [];

    for (let i = 0; i < externalIds.length; i += chunkSize) {
      const chunk = externalIds.slice(i, i + chunkSize);
      if (chunk.length === 0) continue;

      const response = await withDmsLeafRetry(`retrieve files chunk (${instanceSpace})`, () =>
        sdk.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: view.space,
                externalId: view.externalId,
                version: view.version,
              },
            },
          ],
          items: chunk.map((externalId) => ({
            externalId,
            space: instanceSpace,
            instanceType: "node" as const,
          })),
        })
      );

      const results = (response.items || []).map((node) =>
        extractInstanceProps<CogniteFileInstance>(assertCDFNode(node), view)
      );

      allResults.push(...results);
    }

    return allResults;
  } catch (error) {
    log.error("Error retrieving files:", error);
    throw error;
  }
}

/**
 * Retrieve a single file by external ID
 */
export async function retrieveFile(
  sdk: CogniteClient,
  externalId: string,
  viewOverride?: Partial<ViewReference>,
  instanceSpace?: string
): Promise<CogniteFileInstance | undefined> {
  const results = await retrieveFiles(sdk, [externalId], { viewOverride, instanceSpace });
  return results[0];
}

// ============================================================================
// Data Format Conversion Functions
// ============================================================================

/**
 * Convert CDM asset instance to legacy Asset type for UI compatibility
 *
 * This converts CDM data model instances to the Asset interface that existing
 * UI components expect. This is purely a data format conversion - no legacy
 * API calls are made. CDM doesn't have a metadata object, so we create one
 * from available properties.
 */
export function cdmAssetToLegacy(instance: CogniteAssetInstance): Asset {
  // Build synthetic metadata from CDM properties
  const metadata: Record<string, string> = {};

  // Add all CDM properties as metadata (for custom properties)
  // Extract any additional properties that aren't part of the base interface
  const instanceWithCustomProps = instance as Record<string, unknown>;

  Object.keys(instanceWithCustomProps).forEach((key) => {
    const value = instanceWithCustomProps[key];
    // Skip only internal/system properties and undefined values
    if (
      key !== "space" &&
      key !== "parent" &&
      key !== "root" &&
      key !== "id" &&
      value !== undefined &&
      value !== null &&
      typeof value !== "object" // Skip complex objects
    ) {
      metadata[key] = String(value);
    }
  });

  // Add structured properties as metadata fields
  if (instance.assetClass) metadata.assetClass = instance.assetClass;
  if (instance.type) metadata.type = instance.type;
  if (instance.tags && instance.tags.length > 0) {
    metadata.tags = instance.tags.join(", ");
  }
  if (instance.aliases && instance.aliases.length > 0) {
    metadata.aliases = instance.aliases.join(", ");
  }
  if (instance.sourceId) metadata.sourceId = instance.sourceId;
  if (instance.sourceContext) metadata.sourceContext = instance.sourceContext;

  const asset: Partial<Asset> & { externalId: string; metadata: Record<string, string> } = {
    id: instance.id || 0,
    externalId: instance.externalId,
    name: instance.name || instance.externalId || "Unnamed Asset",
    description: instance.description,
    metadata,
    source: instance.source,
    // CDM uses relations, not IDs, so we don't populate parentId/rootId
    createdTime: new Date(),
    lastUpdatedTime: new Date(),
  };

  return asset as Asset;
}

/**
 * Convert CDM time series instance to legacy Timeseries type for UI compatibility
 *
 * This converts CDM data model instances to the Timeseries interface that existing
 * UI components expect. This is purely a data format conversion - no legacy
 * API calls are made.
 */
function extractCdmSourceString(source: unknown): string {
  if (source === null || source === undefined) return "";
  if (typeof source === "string") return source;
  if (typeof source === "object" && "externalId" in source) {
    return (source as { externalId?: string }).externalId || "";
  }
  return "";
}

/** CDM direct-relation assets do not expose numeric IDs — legacy FileInfo expects placeholders. */
function extractLegacyAssetIdsFromCdmAssets(assets: unknown): number[] {
  if (!Array.isArray(assets)) return [];
  return assets
    .filter(
      (a): a is { externalId: string; space: string } =>
        typeof a === "object" && a !== null && "externalId" in a
    )
    .map(() => 0);
}

/**
 * Convert CDM file instance to legacy FileInfo type for UI compatibility
 */
export function cdmFileToLegacy(instance: CogniteFileInstance, fileView: ViewReference): FileInfo {
  const categoryLabel = formatCdmFileCategory(instance.category);
  const instanceAny = instance as Record<string, unknown>;
  const assetIds =
    extractLegacyAssetIdsFromCdmAssets(instanceAny.assets) || instance.assetIds || [];
  return {
    id: instance.id || 0,
    externalId: instance.externalId,
    name: instance.name || "",
    description: instance.description,
    mimeType: instance.mimeType,
    metadata: {
      instanceSpace: instance.space,
      viewSpace: fileView.space,
      viewExternalId: fileView.externalId,
      viewVersion: fileView.version,
      ...(categoryLabel ? { category: categoryLabel } : {}),
    },
    assetIds,
    source: extractCdmSourceString(instance.source),
    createdTime: new Date(instance.uploadedTime || Date.now()),
    lastUpdatedTime: new Date(),
    uploaded: instance.isUploaded ?? true,
    uploadedTime: new Date(instance.uploadedTime || Date.now()),
  } as FileInfo;
}

export function cdmTimeSeriesToLegacy(instance: CogniteTimeSeriesInstance): Timeseries {
  // Build synthetic metadata from CDM properties
  const metadata: Record<string, string> = {};

  // Add all CDM properties as metadata (for custom properties)
  const instanceWithCustomProps = instance as Record<string, unknown>;
  Object.keys(instanceWithCustomProps).forEach((key) => {
    const value = instanceWithCustomProps[key];
    // Skip only internal/system properties and undefined values
    if (
      key !== "space" &&
      key !== "id" &&
      value !== undefined &&
      value !== null &&
      typeof value !== "object" // Skip complex objects
    ) {
      metadata[key] = String(value);
    }
  });

  // Add structured properties as metadata fields
  if (instance.type) metadata.type = instance.type;
  if (instance.tags && instance.tags.length > 0) {
    metadata.tags = instance.tags.join(", ");
  }
  if (instance.aliases && instance.aliases.length > 0) {
    metadata.aliases = instance.aliases.join(", ");
  }
  if (instance.unitExternalId) metadata.unitExternalId = instance.unitExternalId;
  if (instance.sourceId) metadata.sourceId = instance.sourceId;
  if (instance.sourceContext) metadata.sourceContext = instance.sourceContext;

  return {
    id: instance.id || 0,
    externalId: instance.externalId,
    name: instance.name || "",
    description: instance.description,
    metadata,
    unit: instance.unit,
    isStep: instance.isStep || false,
    isString: false,
    assetId: instance.assetId,
    createdTime: new Date(),
    lastUpdatedTime: new Date(),
  } as Timeseries;
}

/**
 * Convert IdEither reference to external ID string
 *
 * Handles both id and externalId references
 */
export function idEitherToExternalId(reference: IdEither): string {
  if ("externalId" in reference && reference.externalId) {
    return reference.externalId;
  }
  if ("id" in reference && reference.id) {
    return String(reference.id);
  }
  throw new Error("Invalid reference: must have either id or externalId");
}
