import { getLimits } from "@/app-config";
import {
  getCdmSpace,
  getCogniteAssetView,
  getCogniteFileView,
  getCogniteTimeSeriesView,
} from "@/utils/cdf/cdm-views";
import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { type AnnotationEdge, isAnnotationEdge } from "@/utils/cdf/type-guards";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

import { filterAnnotationsForDiagramDisplay } from "./annotation-filters";
import type { OrnateFileURLConfig } from "./file-url";
import { sheetCopiesEnabled } from "./sheet-copy-view";
import type { OrnateFileAnnotation } from "./types";

const log = createLogger("file-url/cdf");

const fileUrlCache = new Map<string, { url: string; expiresAt: number }>();

export const FILE_DATA_CACHE_MAX_BYTES_DEFAULT = 300 * 1024 * 1024; // ~300 MB
let fileDataCacheMaxBytes = FILE_DATA_CACHE_MAX_BYTES_DEFAULT;
let fileDataCacheCurrentBytes = 0;

/**
 * File bytes cache keyed by `${space}:${externalId}`.
 * Bounded by total byte size (~300 MB) with no short expiry (safe because pdf.js copies the buffer).
 * Uses Map insertion-order as an LRU: on access, entries are re-inserted to the end.
 */
const fileDataCache = new Map<string, ArrayBuffer>();
/** In-flight fetch promises keyed by cacheKey — prevents concurrent duplicate downloads. */
const fileDataInflight = new Map<string, Promise<ArrayBuffer>>();

function getCachedFileData(key: string): ArrayBuffer | undefined {
  const data = fileDataCache.get(key);
  if (!data) return undefined;
  fileDataCache.delete(key);
  fileDataCache.set(key, data);
  return data;
}

function setCachedFileData(key: string, data: ArrayBuffer): void {
  const existing = fileDataCache.get(key);
  if (existing) {
    fileDataCacheCurrentBytes -= existing.byteLength;
    fileDataCache.delete(key);
  }

  if (data.byteLength > fileDataCacheMaxBytes) {
    return;
  }

  while (
    fileDataCache.size > 0 &&
    fileDataCacheCurrentBytes + data.byteLength > fileDataCacheMaxBytes
  ) {
    const oldestKey = fileDataCache.keys().next().value;
    if (oldestKey === undefined) break;
    const oldestData = fileDataCache.get(oldestKey);
    if (oldestData) {
      fileDataCacheCurrentBytes -= oldestData.byteLength;
    }
    fileDataCache.delete(oldestKey);
  }

  fileDataCache.set(key, data);
  fileDataCacheCurrentBytes += data.byteLength;
}

export function clearFileDataCache(): void {
  fileDataCache.clear();
  fileDataInflight.clear();
  fileUrlCache.clear();
  fileDataCacheCurrentBytes = 0;
}

export function setFileDataCacheMaxBytesForTesting(bytes: number): void {
  fileDataCacheMaxBytes = bytes;
}

export function resetFileDataCacheMaxBytesForTesting(): void {
  fileDataCacheMaxBytes = FILE_DATA_CACHE_MAX_BYTES_DEFAULT;
}

export function getFileDataCacheByteSizeForTesting(): number {
  return fileDataCacheCurrentBytes;
}

export function getFileDataCacheEntryCountForTesting(): number {
  return fileDataCache.size;
}

/** View triplets used to resolve annotation endNode type via instances.retrieve (matches app.json dataModelSettings defaults). */
export type DiagramAnnotationViewConfig = {
  assetView: { space: string; externalId: string; version: string };
  timeSeriesView: { space: string; externalId: string; version: string };
  fileView: { space: string; externalId: string; version: string };
};

function getDefaultDiagramViews(): DiagramAnnotationViewConfig {
  return {
    assetView: getCogniteAssetView(),
    timeSeriesView: getCogniteTimeSeriesView(),
    fileView: getCogniteFileView(),
  };
}

type NodeRef = { space: string; externalId: string };

const nodeRefKey = (r: NodeRef) => `${r.space}:${r.externalId}`;

const RETRIEVE_CHUNK = 500;
const ANNOTATION_CACHE_TTL_MS = 5 * 60 * 1000;
export const ANNOTATION_MAX_STALE_MS = 30 * 60 * 1000;
/** Placeholder in cached DMS annotation ids — replaced per FILE_URL shape on read. */
const ANNOTATION_SHAPE_ID_PLACEHOLDER = "__shape__";

type AnnotationCacheEntry = {
  expiresAt: number;
  fetchedAt: number;
  annotations: OrnateFileAnnotation[];
};

const annotationCache = new Map<string, AnnotationCacheEntry>();
const annotationInflight = new Map<string, Promise<OrnateFileAnnotation[]>>();

let annotationFetchChain: Promise<void> = Promise.resolve();

/** Serialize annotation fetches — overlapping list+membership calls caused 429s on large projects. */
export async function withAnnotationFetchLock<T>(fn: () => Promise<T>): Promise<T> {
  const prior = annotationFetchChain;
  let release!: () => void;
  annotationFetchChain = new Promise<void>((resolve) => {
    release = resolve;
  });
  await prior;
  try {
    return await fn();
  } finally {
    release();
  }
}

export function clearAnnotationFetchCache(): void {
  annotationCache.clear();
  annotationInflight.clear();
}

function diagramViewsCacheKey(views: DiagramAnnotationViewConfig): string {
  return [views.assetView, views.timeSeriesView, views.fileView]
    .map((v) => `${v.space}/${v.externalId}@${v.version}`)
    .join("|");
}

function fileAnnotationCacheKey(
  fileRef: { space: string; externalId: string },
  views: DiagramAnnotationViewConfig
): string {
  return `${fileRef.space}:${fileRef.externalId}:${diagramViewsCacheKey(views)}`;
}

function applyShapeIdToAnnotations(
  annotations: OrnateFileAnnotation[],
  shapeId: string
): OrnateFileAnnotation[] {
  return annotations.map((a) => {
    if (a.id.startsWith(`${ANNOTATION_SHAPE_ID_PLACEHOLDER}-`)) {
      return {
        ...a,
        id: `${shapeId}-${a.id.slice(ANNOTATION_SHAPE_ID_PLACEHOLDER.length + 1)}`,
      };
    }
    return a;
  });
}

type ViewRef = { space: string; externalId: string; version: string };

async function retrieveMembershipRefKeys(
  sdk: CogniteClient,
  nodeRefs: NodeRef[],
  view: ViewRef,
  strict = false
): Promise<Set<string>> {
  const keys = new Set<string>();
  if (nodeRefs.length === 0) return keys;

  const source = {
    type: "view" as const,
    space: view.space,
    externalId: view.externalId,
    version: view.version,
  };

  for (let i = 0; i < nodeRefs.length; i += RETRIEVE_CHUNK) {
    const chunk = nodeRefs.slice(i, i + RETRIEVE_CHUNK);
    try {
      const response = await withDmsLeafRetry(
        `annotation membership retrieve ${view.externalId} chunk ${i / RETRIEVE_CHUNK}`,
        () =>
          sdk.instances.retrieve({
            sources: [{ source }],
            items: chunk.map((ref) => ({
              externalId: ref.externalId,
              space: ref.space,
              instanceType: "node" as const,
            })),
          })
      );
      for (const n of response.items || []) {
        const item = n as { space?: string; externalId?: string };
        if (item.space && item.externalId) {
          keys.add(nodeRefKey({ space: item.space, externalId: item.externalId }));
        }
      }
    } catch (error) {
      if (strict) throw error;
      log.warn("View membership retrieve failed", {
        view: `${view.space}/${view.externalId}@${view.version}`,
        chunkSize: chunk.length,
        error,
      });
    }
  }
  return keys;
}

async function resolveMembershipRefKeys(
  sdk: CogniteClient,
  nodeRefs: NodeRef[],
  views: DiagramAnnotationViewConfig,
  strict = false
): Promise<{ assetKeys: Set<string>; tsKeys: Set<string>; fileKeys: Set<string> }> {
  if (nodeRefs.length === 0) {
    return { assetKeys: new Set(), tsKeys: new Set(), fileKeys: new Set() };
  }
  // Run all three per-view membership queries concurrently. The combined-retrieve path was
  // consistently returning 0 classified items for enterprise asset/file views, causing
  // the fallback to fire every time (1 wasted call + 3 sequential = 4 calls per file).
  // Three concurrent calls through dmsLeafSemaphore (cap 3) is faster and avoids the wasted
  // combined call.
  const [assetKeys, tsKeys, fileKeys] = await Promise.all([
    retrieveMembershipRefKeys(sdk, nodeRefs, views.assetView, strict),
    retrieveMembershipRefKeys(sdk, nodeRefs, views.timeSeriesView, strict),
    retrieveMembershipRefKeys(sdk, nodeRefs, views.fileView, strict),
  ]);
  return { assetKeys, tsKeys, fileKeys };
}

function resolveResourceType(
  refKey: string,
  assetKeys: Set<string>,
  tsKeys: Set<string>,
  fileKeys: Set<string>
): "Asset" | "TimeSeries" | "File" | "Unknown" {
  if (assetKeys.has(refKey)) return "Asset";
  if (tsKeys.has(refKey)) return "TimeSeries";
  if (fileKeys.has(refKey)) return "File";
  return "Unknown";
}

function cogniteErrCode(error: unknown): number | string | undefined {
  if (error == null || typeof error !== "object") return undefined;
  const o = error as Record<string, unknown>;
  if (typeof o.code === "number" || typeof o.code === "string") return o.code;
  const nested = o.error;
  if (nested != null && typeof nested === "object" && "code" in nested) {
    const c = (nested as { code?: unknown }).code;
    if (typeof c === "number" || typeof c === "string") return c;
  }
  return undefined;
}

/**
 * Helper function to retry an async operation with exponential backoff
 */
async function retryWithBackoff<T>(
  operation: () => Promise<T>,
  maxRetries = 3,
  initialDelayMs = 500
): Promise<T> {
  let lastError: unknown;

  for (let attempt = 0; attempt < maxRetries; attempt++) {
    try {
      return await operation();
    } catch (error: unknown) {
      lastError = error;

      // Don't retry on permanent errors — 400 Bad Request and 403 Forbidden are not transient
      if (cogniteErrCode(error) === 403 || cogniteErrCode(error) === 400) {
        throw error;
      }

      // If this is the last attempt, throw the error
      if (attempt === maxRetries - 1) {
        throw error;
      }

      // Wait with exponential backoff before retrying
      const delayMs = initialDelayMs * 2 ** attempt;
      await new Promise((resolve) => setTimeout(resolve, delayMs));
    }
  }

  throw lastError || new Error("Retry failed");
}

type CopyChoice = { copy: InstanceReference | undefined; copiesEnabled: boolean };

const loadFile =
  (sdk: CogniteClient) =>
  async (
    config: OrnateFileURLConfig,
    sourceVersion: string | undefined,
    { copy, copiesEnabled }: CopyChoice
  ) => {
    const fileRef = copy ?? config.fileReference;

    if (!fileRef) {
      log.warn(
        "[file-url/cdf] Shape has no fileReference — PDF will not render. Re-save the blueprint to restore the link.",
        { shapeId: config.id }
      );
      // Return a blank/placeholder URL instead of throwing - allows blueprint to load
      // The shape will render as empty but won't crash the app
      return "about:blank";
    }

    try {
      // FDM-aware retrieval using instanceId (DMS approach)
      if (!fileRef.space || !fileRef.externalId) {
        throw new Error(
          "File reference must include space and externalId for data modeling instances"
        );
      }

      const version =
        sourceVersion ?? (!copy && copiesEnabled ? config.sheetSourceVersion : undefined);
      const cacheKey = version
        ? JSON.stringify([fileRef.space, fileRef.externalId, version])
        : `${fileRef.space}:${fileRef.externalId}`;

      const dataHit = getCachedFileData(cacheKey);
      if (dataHit) {
        return dataHit;
      }

      const inflight = fileDataInflight.get(cacheKey);
      if (inflight) return inflight;

      const fetchPromise = (async (): Promise<ArrayBuffer> => {
        try {
          let downloadUrl: string;
          const signedHit = fileUrlCache.get(cacheKey);
          if (signedHit && Date.now() < signedHit.expiresAt) {
            downloadUrl = signedHit.url;
          } else {
            const downloadUrlResponse = await retryWithBackoff(
              async () => {
                const target = { space: fileRef.space!, externalId: fileRef.externalId };
                const response = await sdk.files
                  .getDownloadUrls([{ instanceId: target }])
                  // Copies an older build uploaded as classic files are addressed by externalId.
                  .catch((error: unknown) =>
                    copy
                      ? sdk.files.getDownloadUrls([{ externalId: copy.externalId }])
                      : Promise.reject(error)
                  );
                if (!response || response.length === 0) throw new Error("FILE_NOT_FOUND");
                if (!response[0].downloadUrl) throw new Error("NO_DOWNLOAD_URL");
                return response;
              },
              copy ? 1 : 5,
              800
            );
            downloadUrl = downloadUrlResponse[0].downloadUrl;
            fileUrlCache.set(cacheKey, {
              url: downloadUrl,
              expiresAt: Date.now() + getLimits().fileUrlCacheTtlMs,
            });
          }

          const response = await fetch(downloadUrl);
          if (!response.ok) throw new Error(`Failed to fetch file: ${response.status}`);
          const data = await response.arrayBuffer();
          setCachedFileData(cacheKey, data);
          return data;
        } finally {
          fileDataInflight.delete(cacheKey);
        }
      })();

      fileDataInflight.set(cacheKey, fetchPromise);
      return await fetchPromise;
    } catch (error: unknown) {
      const msg = error instanceof Error ? error.message : String(error);
      log.error("Error loading file", {
        externalId: fileRef.externalId,
        id: fileRef.id,
        space: fileRef.space,
        errorType: msg,
        errorCode: cogniteErrCode(error),
      });

      // User-friendly error messages
      if (
        msg === "FILE_NOT_FOUND" ||
        cogniteErrCode(error) === 400 ||
        (error !== null &&
          typeof error === "object" &&
          "error" in error &&
          (error as { error?: { code?: unknown } }).error?.code === 400)
      ) {
        throw new Error(
          "File content not available. " +
            `The file metadata exists in the Data Model, but the actual file hasn't been uploaded yet. ` +
            "Please upload the file to CDF Files."
        );
      }

      if (msg === "NO_DOWNLOAD_URL") {
        throw new Error(
          "File found but cannot be downloaded. " +
            "The file may still be processing or the upload was incomplete."
        );
      }

      if (cogniteErrCode(error) === 403) {
        throw new Error(
          "Permission denied. " +
            `You don't have access to download this file. Please contact your administrator.`
        );
      }

      // Generic error
      throw new Error(
        `Unable to load file: ${msg || "Unknown error"}. Please try again or contact support if the problem persists.`
      );
    }
  };

/**
 * Loads a sheet's file. A sheet drawn from its saved copy falls back to the source file when the
 * copy can't be read (permissions, removed by an admin, not there yet).
 */
export const getFileFromCDF =
  (sdk: CogniteClient) => async (config: OrnateFileURLConfig, sourceVersion?: string) => {
    const copiesEnabled = Boolean(
      (config.sheetCopyReference || config.sheetSourceVersion) && (await sheetCopiesEnabled(sdk))
    );
    const load = loadFile(sdk);
    const copy = copiesEnabled ? config.sheetCopyReference : undefined;
    if (!copy || !config.fileReference) return load(config, sourceVersion, { copy, copiesEnabled });
    try {
      return await load(config, sourceVersion, { copy, copiesEnabled });
    } catch (error) {
      log.warn("[file-url/cdf] Saved copy could not be read; using the source file", {
        shapeId: config.id,
        error: error instanceof Error ? error.message : String(error),
      });
      return load(config, sourceVersion, { copy: undefined, copiesEnabled });
    }
  };

function isDiagramAnnotationQueryEdge(edge: unknown): edge is AnnotationEdge & {
  properties: {
    cdf_cdm: { "CogniteDiagramAnnotation/v1": Record<string, unknown> };
  };
} {
  if (!isAnnotationEdge(edge)) return false;
  const props = edge.properties?.cdf_cdm?.["CogniteDiagramAnnotation/v1"];
  if (props === null || typeof props !== "object") return false;
  const p = props as Record<string, unknown>;
  return (
    p.startNodeXMin !== undefined &&
    p.startNodeXMax !== undefined &&
    p.startNodeYMin !== undefined &&
    p.startNodeYMax !== undefined
  );
}

export type RawCDFBox = {
  xMax: string;
  yMax: string;
  xMin: string;
  yMin: string;
};

function getCogniteDiagramAnnotationView() {
  return {
    type: "view" as const,
    space: getCdmSpace(),
    externalId: "CogniteDiagramAnnotation",
    version: "v1",
  };
}

const ANNOTATION_LIST_PAGE_SIZE = 1000;
const MAX_ANNOTATION_LIST_PAGES = 500;

function getAnnotationStartNodeSpaces(): readonly string[] {
  return [getCdmSpace()];
}

/**
 * Build startNode filters for diagram annotation edges.
 * DMS requires full `{ space, externalId }` on direct-relation filters — partial refs 400.
 * Asset annotations may reference the file from cdf_cdm even when the shape's file lives elsewhere.
 */
function diagramAnnotationStartNodeFilter(fileRef: { space: string; externalId: string }) {
  const candidates: Array<{ space: string; externalId: string }> = [];
  const seen = new Set<string>();

  const add = (space: string, externalId: string) => {
    const key = `${space}:${externalId}`;
    if (seen.has(key)) return;
    seen.add(key);
    candidates.push({ space, externalId });
  };

  add(fileRef.space, fileRef.externalId);
  for (const space of getAnnotationStartNodeSpaces()) {
    add(space, fileRef.externalId);
  }

  if (candidates.length === 1) {
    return {
      equals: {
        property: ["edge", "startNode"],
        value: candidates[0],
      },
    };
  }

  return {
    or: candidates.map((value) => ({
      equals: {
        property: ["edge", "startNode"],
        value,
      },
    })),
  };
}

async function listDiagramAnnotationEdgesForFile(
  sdk: CogniteClient,
  fileRef: { space: string; externalId: string }
): Promise<unknown[]> {
  const allEdges: unknown[] = [];
  let cursor: string | undefined;
  let pageIndex = 0;

  for (; pageIndex < MAX_ANNOTATION_LIST_PAGES; pageIndex++) {
    const response = await withDmsLeafRetry(
      `getAnnotationsFromCDF diagram annotations list (page ${pageIndex + 1})`,
      () =>
        sdk.instances.list({
          instanceType: "edge",
          sources: [{ source: getCogniteDiagramAnnotationView() }],
          filter: diagramAnnotationStartNodeFilter(fileRef),
          limit: ANNOTATION_LIST_PAGE_SIZE,
          ...(cursor ? { cursor } : {}),
        })
    );

    const batch = response.items ?? [];
    allEdges.push(...batch);

    const nextCursor = response.nextCursor;
    if (!nextCursor || nextCursor.length === 0) {
      break;
    }
    if (batch.length === 0) {
      log.warn(
        "[getAnnotationsFromCDF] Empty annotation list page with non-empty cursor; stopping pagination"
      );
      break;
    }
    cursor = nextCursor;
  }

  if (pageIndex >= MAX_ANNOTATION_LIST_PAGES) {
    log.warn(
      `[getAnnotationsFromCDF] Annotation list pagination stopped after ${MAX_ANNOTATION_LIST_PAGES} pages; further pages omitted`
    );
  }

  return allEdges;
}

const DIAGRAM_ASSET_LINK_TYPE = "diagrams.AssetLink";
const DIAGRAM_FILE_LINK_TYPE = "diagrams.FileLink";
const DIAGRAM_TIMESERIES_LINK_TYPE = "diagrams.TimeSeriesLink";

function edgeTypeExternalId(edge: AnnotationEdge): string | undefined {
  const extId = edge.type?.externalId;
  return typeof extId === "string" && extId.length > 0 ? extId : undefined;
}

function resourceTypeFromDiagramEdgeType(
  edgeTypeExtId: string | undefined
): "Asset" | "TimeSeries" | "File" | null {
  if (edgeTypeExtId === DIAGRAM_ASSET_LINK_TYPE) return "Asset";
  if (edgeTypeExtId === DIAGRAM_FILE_LINK_TYPE) return "File";
  if (edgeTypeExtId === DIAGRAM_TIMESERIES_LINK_TYPE) return "TimeSeries";
  return null;
}

async function mapDiagramAnnotationEdgesToOrnate(
  sdk: CogniteClient,
  filteredEdges: Array<
    AnnotationEdge & {
      properties: {
        cdf_cdm: { "CogniteDiagramAnnotation/v1": Record<string, unknown> };
      };
    }
  >,
  views: DiagramAnnotationViewConfig,
  strict = false
): Promise<OrnateFileAnnotation[]> {
  if (filteredEdges.length === 0) {
    return [];
  }

  const uniqueRefs: NodeRef[] = [];
  const seen = new Set<string>();
  for (const edge of filteredEdges) {
    const endNode = edge.endNode;
    const space = endNode?.space;
    const externalId = endNode?.externalId;
    if (!space || !externalId) continue;
    const k = nodeRefKey({ space, externalId });
    if (seen.has(k)) continue;
    seen.add(k);
    uniqueRefs.push({ space, externalId });
  }

  const { assetKeys, tsKeys, fileKeys } = await resolveMembershipRefKeys(
    sdk,
    uniqueRefs,
    views,
    strict
  );

  log.debug("[getAnnotationsFromCDF] Membership keys resolved", {
    uniqueRefsCount: uniqueRefs.length,
    assetKeysCount: assetKeys.size,
    tsKeysCount: tsKeys.size,
    fileKeysCount: fileKeys.size,
    views: {
      assetView: `${views.assetView.space}/${views.assetView.externalId}@${views.assetView.version}`,
      timeSeriesView: `${views.timeSeriesView.space}/${views.timeSeriesView.externalId}@${views.timeSeriesView.version}`,
      fileView: `${views.fileView.space}/${views.fileView.externalId}@${views.fileView.version}`,
    },
  });

  return filteredEdges.map((edge) => {
    const props = edge.properties!.cdf_cdm["CogniteDiagramAnnotation/v1"];
    const endNode = edge.endNode;
    const pageNumber = props?.startNodePageNumber ? Number(props.startNodePageNumber) : 1;
    const nodeSpace = endNode?.space;
    const nodeExt = endNode?.externalId;
    const refKey =
      nodeSpace && nodeExt ? nodeRefKey({ space: nodeSpace, externalId: nodeExt }) : "";
    const fromEdgeType = resourceTypeFromDiagramEdgeType(edgeTypeExternalId(edge));
    const fromMembership = refKey
      ? resolveResourceType(refKey, assetKeys, tsKeys, fileKeys)
      : "Unknown";
    const resourceType =
      fromEdgeType ?? (fromMembership !== "Unknown" ? fromMembership : "Unknown");

    if (resourceType === "Unknown" && nodeExt) {
      log.warn("Annotation endNode not found in configured asset/timeSeries/file views", {
        externalId: nodeExt,
        space: nodeSpace,
        refKey,
        isInAssetKeys: assetKeys.has(refKey),
        isInTsKeys: tsKeys.has(refKey),
        isInFileKeys: fileKeys.has(refKey),
      });
    }

    return {
      id: `${ANNOTATION_SHAPE_ID_PLACEHOLDER}-${edge.externalId}`,
      x: Number(props.startNodeXMin),
      y: Number(props.startNodeYMin),
      width: Number(props.startNodeXMax) - Number(props.startNodeXMin),
      height: Number(props.startNodeYMax) - Number(props.startNodeYMin),
      resourceType,
      source: "dms" as const,
      metadata: {
        assetExternalId: resourceType === "Asset" ? nodeExt : undefined,
        assetSpace: resourceType === "Asset" ? nodeSpace : undefined,
        timeseriesExternalId: resourceType === "TimeSeries" ? nodeExt : undefined,
        timeseriesSpace: resourceType === "TimeSeries" ? nodeSpace : undefined,
        fileExternalId: resourceType === "File" ? nodeExt : undefined,
        fileSpace: resourceType === "File" ? nodeSpace : undefined,
        status:
          props.status !== undefined && props.status !== null ? String(props.status) : undefined,
        text: (() => {
          const t = props.endNodeText ?? props.startNodeText;
          return t !== undefined && t !== null ? String(t) : undefined;
        })(),
        page: pageNumber,
      },
    };
  });
}

async function fetchAnnotationsForFileRef(
  sdk: CogniteClient,
  fileRef: { space: string; externalId: string },
  views: DiagramAnnotationViewConfig,
  _numericFileId?: number,
  strict = false
): Promise<OrnateFileAnnotation[]> {
  const allAnnotationEdges = await listDiagramAnnotationEdgesForFile(sdk, fileRef);

  log.debug(`[getAnnotationsFromCDF] DMS list returned ${allAnnotationEdges.length} edges`);

  const filteredEdges = allAnnotationEdges.filter(isDiagramAnnotationQueryEdge);

  log.debug(
    `[getAnnotationsFromCDF] Filtered to ${filteredEdges.length} valid annotations with geometry`
  );

  if (filteredEdges.length > 0) {
    const edgesWithEndNodes = filteredEdges.filter((e) => e.endNode);
    const first = filteredEdges[0];
    log.debug(
      `[getAnnotationsFromCDF] Edges with endNode: ${edgesWithEndNodes.length}/${filteredEdges.length}`,
      {
        sampleEdge: first?.endNode
          ? {
              space: first.endNode.space,
              externalId: first.endNode.externalId,
            }
          : "NO_END_NODE",
      }
    );
  }

  const annotations = await mapDiagramAnnotationEdgesToOrnate(sdk, filteredEdges, views, strict);

  log.debug("[getAnnotationsFromCDF] Created annotations", {
    count: annotations.length,
    withAssets: annotations.filter((a) => a.metadata.assetExternalId).length,
    withTimeSeries: annotations.filter((a) => a.metadata.timeseriesExternalId).length,
    withFiles: annotations.filter((a) => a.metadata.fileExternalId).length,
  });

  return filterAnnotationsForDiagramDisplay(annotations);
}

export type GetAnnotationsOptions = {
  /** Maximum staleness in milliseconds accepted by the caller (e.g. up to 30 min on parked raster hit). */
  maxStaleMs?: number;
  /**
   * Read CDF now, ignoring the cache and requests already in flight, and throw when the read (or
   * a view lookup) fails: a failed read must not look like "no annotations". The result replaces
   * the cache entry; other entries are left alone.
   */
  fresh?: boolean;
  /** Fresh reads only: once aborted, a read still waiting for the fetch lock throws instead. */
  signal?: AbortSignal;
};

export const getAnnotationsFromCDF =
  (sdk: CogniteClient, diagramViews?: DiagramAnnotationViewConfig | null) =>
  async (
    config: OrnateFileURLConfig,
    options?: GetAnnotationsOptions
  ): Promise<OrnateFileAnnotation[]> => {
    const fileRef = config.fileReference;

    if (!fileRef) {
      throw new Error("Config has no CDF file reference, could not load");
    }

    if (!fileRef.space || !fileRef.externalId) {
      throw new Error(
        "File reference must include space and externalId for data modeling instances"
      );
    }

    const views = diagramViews ?? getDefaultDiagramViews();
    const cacheKey = fileAnnotationCacheKey(
      { space: fileRef.space, externalId: fileRef.externalId },
      views
    );

    if (options?.fresh) {
      const { signal } = options;
      const annotations = await withAnnotationFetchLock(() => {
        signal?.throwIfAborted();
        return fetchAnnotationsForFileRef(
          sdk,
          { space: fileRef.space, externalId: fileRef.externalId },
          views,
          config.fileId,
          true
        );
      });
      annotationCache.set(cacheKey, {
        annotations,
        expiresAt: Date.now() + ANNOTATION_CACHE_TTL_MS,
        fetchedAt: Date.now(),
      });
      return applyShapeIdToAnnotations(annotations, config.id);
    }

    const now = Date.now();
    const cached = annotationCache.get(cacheKey);
    const maxStaleMs =
      options?.maxStaleMs ??
      config.maxAnnotationStaleMs ??
      (config.acceptStaleAnnotations ? ANNOTATION_MAX_STALE_MS : 0);

    if (cached) {
      if (cached.expiresAt > now) {
        return applyShapeIdToAnnotations(cached.annotations, config.id);
      }
      const fetchedAt = cached.fetchedAt ?? cached.expiresAt - ANNOTATION_CACHE_TTL_MS;
      if (maxStaleMs > 0 && now - fetchedAt <= maxStaleMs) {
        if (!annotationInflight.has(cacheKey)) {
          const bgRefresh = withAnnotationFetchLock(() =>
            fetchAnnotationsForFileRef(
              sdk,
              { space: fileRef.space, externalId: fileRef.externalId },
              views,
              config.fileId
            )
          )
            .then((annotations) => {
              annotationCache.set(cacheKey, {
                annotations,
                expiresAt: Date.now() + ANNOTATION_CACHE_TTL_MS,
                fetchedAt: Date.now(),
              });
              return annotations;
            })
            .catch((error: unknown) => {
              const msg = error instanceof Error ? error.message : String(error);
              log.error("Error refreshing annotations in background", {
                error: msg,
                errorCode: cogniteErrCode(error),
                fileRef,
              });
              return [] as OrnateFileAnnotation[];
            })
            .finally(() => {
              annotationInflight.delete(cacheKey);
            });
          annotationInflight.set(cacheKey, bgRefresh);
        }
        return applyShapeIdToAnnotations(cached.annotations, config.id);
      }
    }

    let inflight = annotationInflight.get(cacheKey);
    if (!inflight) {
      inflight = withAnnotationFetchLock(() =>
        fetchAnnotationsForFileRef(
          sdk,
          { space: fileRef.space, externalId: fileRef.externalId },
          views,
          config.fileId
        )
      )
        .then((annotations) => {
          annotationCache.set(cacheKey, {
            annotations,
            expiresAt: Date.now() + ANNOTATION_CACHE_TTL_MS,
            fetchedAt: Date.now(),
          });
          return annotations;
        })
        .catch((error: unknown) => {
          const msg = error instanceof Error ? error.message : String(error);
          log.error("Error loading annotations", {
            error: msg,
            errorCode: cogniteErrCode(error),
            fileRef,
          });
          return [] as OrnateFileAnnotation[];
        })
        .finally(() => {
          annotationInflight.delete(cacheKey);
        });
      annotationInflight.set(cacheKey, inflight);
    }

    const annotations = await inflight;
    return applyShapeIdToAnnotations(annotations, config.id);
  };
