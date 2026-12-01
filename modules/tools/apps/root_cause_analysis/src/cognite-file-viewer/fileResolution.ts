import type { CogniteClient, FileInfo } from '@cognite/sdk';

import {
  getComputedMimeType,
  isNativelySupportedMimeType,
  doesDocumentPreviewApiSupportFile,
  isOutlookMsgFile,
  DocumentMimeType,
  OutlookMessageMimeType,
} from './mimeTypes';

import { authenticatedPost } from '@/services/cdfHttp';


// ============================================================================
// Cache
// ============================================================================

/** CDF URLs expire after 60 min with extendedExpiration — refresh at 59 min. */
const URL_CACHE_EXPIRE_MS = 59 * 60 * 1000;
const MAX_CACHE_SIZE = 200;

interface CacheEntry {
  url?: string;
  pdfData?: Uint8Array;
  mimeType: string;
  expiresAt: number;
}

const urlCache = new Map<string, CacheEntry>();

function removeCacheEntry(key: string): void {
  urlCache.delete(key);
}

/** Evict expired entries; if still over limit, drop oldest inserted. */
function evictStaleEntries(): void {
  const now = Date.now();
  for (const [key, entry] of urlCache) {
    if (entry.expiresAt <= now) {
      removeCacheEntry(key);
    }
  }
  if (urlCache.size > MAX_CACHE_SIZE) {
    for (const key of Array.from(urlCache.keys()).slice(0, urlCache.size - MAX_CACHE_SIZE)) {
      removeCacheEntry(key);
    }
  }
}

export function clearFileCache(fileId: number, project?: string): void {
  const prefix = project ? `${project}:` : '';
  removeCacheEntry(`${prefix}${fileId}`);
}

export function clearAllFileCache(): void {
  for (const key of Array.from(urlCache.keys())) {
    removeCacheEntry(key);
  }
}

// ============================================================================
// Download URL helpers
// ============================================================================

/**
 * Get download URL with extended expiration (59 min instead of default ~30 min).
 * The JS SDK doesn't expose `extendedExpiration`, so we call the API directly.
 */
async function getDownloadUrlExtended(
  client: CogniteClient,
  fileId: number,
): Promise<string> {
  const result = await authenticatedPost<{ items: Array<{ downloadUrl: string }> }>(
    client,
    `/api/v1/projects/${client.project}/files/downloadlink`,
    {
      data: { items: [{ id: fileId }] },
      params: { extendedExpiration: true },
    },
  );
  const downloadUrl = result.data.items[0]?.downloadUrl;
  if (!downloadUrl) throw new Error(`No download URL for file ${fileId}`);
  return downloadUrl;
}

/**
 * Fetch converted PDF bytes via the authenticated Document Preview API.
 *
 * Returns in-memory bytes so PDF.js can load without fetch(blob:...) — required
 * under Flows CSP where connect-src does not allow blob: URLs.
 */
async function getPdfPreviewData(
  client: CogniteClient,
  fileId: number,
): Promise<Uint8Array> {
  const pdfBytes = await client.documents.preview.documentAsPdf(fileId);
  return pdfBytes instanceof Uint8Array
    ? pdfBytes
    : new Uint8Array(pdfBytes);
}

// ============================================================================
// Main resolution function
// ============================================================================

export interface ResolvedFileConfig {
  url?: string;
  pdfData?: Uint8Array;
  mimeType: string;
}

/**
 * Resolve a CDF file to a download URL and effective MIME type.
 *
 * Strategy:
 * 1. Natively supported (images, PDF, text) → direct download with extended expiry
 * 2. Office documents → PDF conversion via Document Preview API (authenticated bytes)
 * 3. Otherwise → throws
 *
 * TIFF images use the same downloadlink path as Fusion; CogniteFileViewer decodes
 * them client-side because browsers cannot render TIFF in an img element.
 *
 * Results are cached for 59 minutes.
 */
export async function resolveFileDownloadConfig(
  client: CogniteClient,
  file: FileInfo,
): Promise<ResolvedFileConfig> {
  const cacheKey = `${client.project}:${file.id}`;
  const now = Date.now();
  const cached = urlCache.get(cacheKey);
  if (cached && cached.expiresAt > now) {
    return {
      url: cached.url,
      pdfData: cached.pdfData,
      mimeType: cached.mimeType,
    };
  }

  const computedMimeType = getComputedMimeType(file);

  let resolved: ResolvedFileConfig;

  if (computedMimeType && isNativelySupportedMimeType(computedMimeType)) {
    const url = await getDownloadUrlExtended(client, file.id);
    resolved = { url, mimeType: computedMimeType };
  } else if (isOutlookMsgFile(file)) {
    const url = await getDownloadUrlExtended(client, file.id);
    resolved = { url, mimeType: OutlookMessageMimeType.MSG };
  } else if (doesDocumentPreviewApiSupportFile(file)) {
    const pdfData = await getPdfPreviewData(client, file.id);
    resolved = { pdfData, mimeType: DocumentMimeType.PDF };
  } else {
    throw new Error(
      `Unsupported file type (id: ${file.id}, name: ${file.name}, mimeType: ${file.mimeType})`,
    );
  }

  urlCache.set(cacheKey, {
    ...resolved,
    expiresAt: now + URL_CACHE_EXPIRE_MS,
  });
  evictStaleEntries();
  return resolved;
}
