import type { OrnateFileAnnotation } from "./types";

export type ParkedRasterEntry = {
  image: CanvasImageSource;
  rasterWidth: number;
  rasterHeight: number;
  pageUnscaledW: number;
  pageUnscaledH: number;
  pdfMaxPages: number | undefined;
  /** Annotations the sheet last loaded; a restore reuses them instead of fetching again. */
  annotations?: OrnateFileAnnotation[];
};

type InternalParkedEntry = ParkedRasterEntry & {
  parkedAt: number;
};

export const MAX_PARKED_ENTRIES = 6;
export const PARKED_RASTER_TTL_MS = 10 * 60 * 1000; // 10 minutes

export function buildParkedRasterKey(space: string, externalId: string, page: number): string {
  return `${space}:${externalId}#${page}`;
}

const parkedRasters = new Map<string, InternalParkedEntry>();

function closeImageBitmap(image: CanvasImageSource): void {
  if (typeof ImageBitmap !== "undefined" && image instanceof ImageBitmap) {
    try {
      image.close();
    } catch {
      // Best-effort close
    }
  }
}

/**
 * Park a rendered PDF base raster for fast restore on undo or sheet reload.
 * Keeps at most 6 entries for up to 10 minutes. Parking a 7th evicts the oldest.
 */
export function parkRaster(key: string, entry: ParkedRasterEntry): void {
  const existing = parkedRasters.get(key);
  if (existing) {
    if (existing.image !== entry.image) {
      closeImageBitmap(existing.image);
    }
    parkedRasters.delete(key);
  }

  const now = Date.now();
  // Evict any expired entries
  for (const [k, item] of parkedRasters.entries()) {
    if (now - item.parkedAt >= PARKED_RASTER_TTL_MS) {
      closeImageBitmap(item.image);
      parkedRasters.delete(k);
    }
  }

  // If still at capacity, evict the oldest entry
  while (parkedRasters.size >= MAX_PARKED_ENTRIES) {
    const oldestKey = parkedRasters.keys().next().value;
    if (oldestKey === undefined) break;
    const oldest = parkedRasters.get(oldestKey);
    if (oldest) {
      closeImageBitmap(oldest.image);
    }
    parkedRasters.delete(oldestKey);
  }

  parkedRasters.set(key, {
    ...entry,
    parkedAt: now,
  });
}

/**
 * Remove and return a parked raster entry (transfer of ownership).
 * If expired, closes the bitmap and returns null.
 */
export function takeParkedRaster(key: string): ParkedRasterEntry | null {
  const item = parkedRasters.get(key);
  if (!item) return null;

  parkedRasters.delete(key);

  const now = Date.now();
  if (now - item.parkedAt >= PARKED_RASTER_TTL_MS) {
    closeImageBitmap(item.image);
    return null;
  }

  return {
    image: item.image,
    rasterWidth: item.rasterWidth,
    rasterHeight: item.rasterHeight,
    pageUnscaledW: item.pageUnscaledW,
    pageUnscaledH: item.pageUnscaledH,
    pdfMaxPages: item.pdfMaxPages,
    annotations: item.annotations,
  };
}

/**
 * Close all parked bitmaps and clear the cache (called when viewer is destroyed).
 */
export function clearParkedRasters(): void {
  for (const item of parkedRasters.values()) {
    closeImageBitmap(item.image);
  }
  parkedRasters.clear();
}

export function getParkedRasterCountForTesting(): number {
  return parkedRasters.size;
}
