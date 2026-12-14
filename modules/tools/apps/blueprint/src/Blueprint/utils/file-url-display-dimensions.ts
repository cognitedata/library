/**
 * Resolve FILE_URL ornate shape display width/height for persistence and Canvas export.
 * Konva group attrs may be 0 before load; Image child often holds the real size.
 */

import { createLogger } from "@/utils/logger";

const log = createLogger("file-url-display-dimensions");

/** Parse serialized ornate child (object or JSON string). */
export function parseOrnateChild(raw: unknown): Record<string, unknown> | null {
  if (raw == null) return null;
  if (typeof raw === "string") {
    try {
      return JSON.parse(raw) as Record<string, unknown>;
    } catch {
      return null;
    }
  }
  if (typeof raw === "object") {
    return raw as Record<string, unknown>;
  }
  return null;
}

export type FileUrlDimensionSource =
  | "attrs"
  | "attrs.image"
  | "child:Image"
  | `child:${string}`
  | "none";

/**
 * Best-effort width/height for FILE_URL groups (attrs, image natural size, or any child — prefer Image).
 */
export function extractFileUrlDisplayDimensions(
  shape: { attrs?: Record<string, unknown>; children?: unknown[] },
  scaleX: number,
  scaleY: number,
  logPrefix?: string
): { width: number; height: number; source: FileUrlDimensionSource } {
  const attrs = shape.attrs ?? {};
  const widthFromAttrs = (Number(attrs.width) || 0) * scaleX;
  const heightFromAttrs = (Number(attrs.height) || 0) * scaleY;

  if (widthFromAttrs > 0 && heightFromAttrs > 0) {
    return { width: widthFromAttrs, height: heightFromAttrs, source: "attrs" };
  }

  const imageRef = attrs.image;
  if (imageRef && typeof imageRef === "object") {
    const iw = Number((imageRef as { width?: number }).width) || 0;
    const ih = Number((imageRef as { height?: number }).height) || 0;
    if (iw > 0 && ih > 0) {
      return {
        width: iw * scaleX,
        height: ih * scaleY,
        source: "attrs.image",
      };
    }
  }

  const children = shape.children;
  if (children?.length) {
    let bestImageW = 0;
    let bestImageH = 0;
    let bestAnyW = 0;
    let bestAnyH = 0;
    let bestAnyClass: string | undefined;

    for (let i = 0; i < children.length; i += 1) {
      const child = parseOrnateChild(children[i]);
      if (!child) continue;
      const cls = child.className as string | undefined;
      const childAttrs = (child.attrs as Record<string, unknown> | undefined) ?? {};
      const aw = Number(childAttrs.width) || 0;
      const ah = Number(childAttrs.height) || 0;
      if (aw <= 0 || ah <= 0) continue;

      if (cls === "Image") {
        const area = aw * ah;
        if (area > bestImageW * bestImageH) {
          bestImageW = aw;
          bestImageH = ah;
        }
      } else {
        const area = aw * ah;
        if (area > bestAnyW * bestAnyH) {
          bestAnyW = aw;
          bestAnyH = ah;
          bestAnyClass = cls;
        }
      }
    }

    if (bestImageW > 0 && bestImageH > 0) {
      if (logPrefix) {
        log.debug(`${logPrefix} FILE_URL dimensions from Image child`, {
          shapeId: attrs.id,
          width: bestImageW * scaleX,
          height: bestImageH * scaleY,
        });
      }
      return {
        width: bestImageW * scaleX,
        height: bestImageH * scaleY,
        source: "child:Image",
      };
    }
    if (bestAnyW > 0 && bestAnyH > 0) {
      if (logPrefix) {
        log.debug(`${logPrefix} FILE_URL dimensions from child`, {
          shapeId: attrs.id,
          className: bestAnyClass,
          width: bestAnyW * scaleX,
          height: bestAnyH * scaleY,
        });
      }
      return {
        width: bestAnyW * scaleX,
        height: bestAnyH * scaleY,
        source: `child:${bestAnyClass ?? "unknown"}` as FileUrlDimensionSource,
      };
    }
  }

  if (logPrefix) {
    log.debug(`${logPrefix} FILE_URL dimensions missing; will use fallback`, {
      shapeId: attrs.id,
      attrsWidth: attrs.width,
      attrsHeight: attrs.height,
      childCount: children?.length ?? 0,
    });
  }
  return { width: 0, height: 0, source: "none" };
}
