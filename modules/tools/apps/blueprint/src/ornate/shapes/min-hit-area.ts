import Konva from "konva";

import { getAttachmentHostId } from "../attachment";

/** Thin rectangles and lines are at least this wide to the pointer, whatever the zoom. */
export const MIN_HIT_SCREEN_PX = 8;

/** Canvas units per screen pixel along each axis at the shape's current zoom. */
function unitsPerPixel(shape: Konva.Shape): { x: number; y: number } {
  const scale = shape.getAbsoluteScale();
  return { x: 1 / (Math.abs(scale.x) || 1), y: 1 / (Math.abs(scale.y) || 1) };
}

/** Overlays on a document or an asset (diagram annotation boxes, time series boxes) keep their own. */
const keepsOwnHitArea = (shape: Konva.Shape) => getAttachmentHostId(shape) !== undefined;

/** Adds the minimum hit rectangle to a rect whose own hit path is already drawn. */
export function addMinHitRect(context: Konva.Context, shape: Konva.Rect): void {
  if (keepsOwnHitArea(shape)) return;
  const units = unitsPerPixel(shape);
  const width = shape.width();
  const height = shape.height();
  const hitWidth = Math.max(Math.abs(width), MIN_HIT_SCREEN_PX * units.x);
  const hitHeight = Math.max(Math.abs(height), MIN_HIT_SCREEN_PX * units.y);
  if (hitWidth === Math.abs(width) && hitHeight === Math.abs(height)) return;
  context.beginPath();
  context.rect(width / 2 - hitWidth / 2, height / 2 - hitHeight / 2, hitWidth, hitHeight);
  context.closePath();
  context.setAttr("fillStyle", shape.colorKey);
  context.fill();
}

function rectHitFunc(context: Konva.Context, shape: Konva.Rect): void {
  shape._sceneFunc(context);
  addMinHitRect(context, shape);
}

function lineHitFunc(context: Konva.Context, shape: Konva.Line): void {
  shape._sceneFunc(context);
  // No points means no path was traced: stroking now would claim the previous shape's path.
  if (keepsOwnHitArea(shape) || shape.points().length < 2 || !shape.strokeScaleEnabled()) return;
  const units = unitsPerPixel(shape);
  const minWidth = MIN_HIT_SCREEN_PX * Math.max(units.x, units.y);
  const hitStrokeWidth = shape.hitStrokeWidth();
  const width = hitStrokeWidth === "auto" ? shape.strokeWidth() : hitStrokeWidth;
  if (width >= minWidth) return;
  context.setAttr("lineWidth", minWidth);
  context.setAttr("lineCap", "round");
  context.setAttr("lineJoin", "round");
  context.setAttr("strokeStyle", shape.colorKey);
  context.stroke();
}

/**
 * Gives a rect or a line a hit area at least MIN_HIT_SCREEN_PX across on screen, so a thin one can
 * still be clicked at any zoom. Its own hit area is kept, so shapes larger than that hit exactly
 * as before. Runtime only: it uses Konva's fallback hit function, never an attr, so nothing is
 * saved, and a custom `hitFunc` attr still wins.
 */
export function installMinHitArea(shape: Konva.Rect | Konva.Line): void {
  if (shape instanceof Konva.Line) {
    Object.assign(shape, { _hitFunc: lineHitFunc });
  } else {
    Object.assign(shape, { _hitFunc: rectHitFunc });
  }
}
