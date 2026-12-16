import type Konva from "konva";
import type { Group } from "konva/lib/Group";

export type ZoomRect = { x: number; y: number; width: number; height: number };
export type ZoomViewport = { width: number; height: number };
export type ZoomAnchor = "center" | "top-left";

/** Stage `location` for `CogniteOrnate.zoomTo` from a target rect in stage space. */
export function zoomStageLocationForRect(
  rect: ZoomRect,
  viewport: ZoomViewport,
  scale: number,
  anchor: ZoomAnchor = "center",
  padding = 48
): { x: number; y: number } {
  const halfW = viewport.width / 2;
  const halfH = viewport.height / 2;
  if (anchor === "top-left") {
    return {
      x: (padding - halfW - scale * rect.x) / scale,
      y: (padding - halfH - scale * rect.y) / scale,
    };
  }
  return {
    x: -rect.x - rect.width / 2,
    y: -rect.y - rect.height / 2,
  };
}

/** Smallest rect containing every input rect; undefined for an empty list. */
export function unionZoomRects(rects: ZoomRect[]): ZoomRect | undefined {
  if (rects.length === 0) return undefined;
  let left = Number.POSITIVE_INFINITY;
  let top = Number.POSITIVE_INFINITY;
  let right = Number.NEGATIVE_INFINITY;
  let bottom = Number.NEGATIVE_INFINITY;
  for (const r of rects) {
    left = Math.min(left, r.x);
    top = Math.min(top, r.y);
    right = Math.max(right, r.x + r.width);
    bottom = Math.max(bottom, r.y + r.height);
  }
  return { x: left, y: top, width: right - left, height: bottom - top };
}

/** Largest scale (within `[min, max]`) at which `rect` fits in `viewport` inset by `padding`. */
export function fitScaleForRect(
  rect: ZoomRect,
  viewport: ZoomViewport,
  padding: number,
  min: number,
  max: number
): number {
  const availW = Math.max(1, viewport.width - 2 * padding);
  const availH = Math.max(1, viewport.height - 2 * padding);
  const scaleW = rect.width > 0 ? availW / rect.width : Number.POSITIVE_INFINITY;
  const scaleH = rect.height > 0 ? availH / rect.height : Number.POSITIVE_INFINITY;
  const raw = Math.min(scaleW, scaleH);
  if (!Number.isFinite(raw)) return max;
  return Math.min(Math.max(raw, min), max);
}

/**
 * FILE_URL groups include filename labels and annotation rects outside the PDF box.
 * Zoom to `pdf-content` when present so navigation lands on the document, not between cards.
 */
export function resolveOrnateZoomRect(node: Konva.Node, stage: Konva.Stage): ZoomRect {
  if (node.attrs?.type === "FILE_URL") {
    const group = node as Group;
    const pdfContent = group.findOne((n: Konva.Node) => n.name() === "pdf-content");
    if (pdfContent) {
      // eslint-disable-next-line @typescript-eslint/ban-ts-comment
      // @ts-ignore - relativeTo accepts stage
      return pdfContent.getClientRect({ relativeTo: stage });
    }
    const pos = node.getAbsolutePosition();
    return {
      x: pos.x,
      y: pos.y,
      width: node.width() * node.scaleX(),
      height: node.height() * node.scaleY(),
    };
  }
  // eslint-disable-next-line @typescript-eslint/ban-ts-comment
  // @ts-ignore - relativeTo accepts stage
  return node.getClientRect({ relativeTo: stage });
}
