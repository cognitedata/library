import type { CogniteOrnate } from "@/ornate";
import {
  type ZoomRect,
  fitScaleForRect,
  resolveOrnateZoomRect,
  unionZoomRects,
} from "@/ornate/ornate-zoom";

/** Pans to the shapes' union, zooming out only when they don't fit at the current scale. */
export function frameShapesInView(viewer: CogniteOrnate, shapeIds: string[]): void {
  const rects: ZoomRect[] = [];
  for (const id of shapeIds) {
    const node = viewer.getNodeById(id, { silent: true });
    if (node) rects.push(resolveOrnateZoomRect(node, viewer.stage));
  }
  const union = unionZoomRects(rects);
  if (!union) return;
  const viewport = { width: viewer.stage.width(), height: viewer.stage.height() };
  const fit = fitScaleForRect(union, viewport, 48, viewer.constants.SCALE_MIN, 1);
  const scale = Math.min(viewer.stage.scaleX(), fit);
  viewer.zoomTo({ x: -(union.x + union.width / 2), y: -(union.y + union.height / 2) }, { scale });
}
