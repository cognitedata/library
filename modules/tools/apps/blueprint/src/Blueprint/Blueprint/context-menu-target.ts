import Konva from "konva";

import type { CogniteOrnate } from "@/ornate";
import { MIN_HIT_SCREEN_PX } from "@/ornate/shapes/min-hit-area";
import { isUserHidden } from "@/ornate/visibility";

/**
 * The selectable node under the pointer, topmost first, looking through the selection frame the
 * way a left click does. Without it a right click on a shape that sits on a selected sheet lands
 * on the frame and acts on the sheet.
 */
export function selectableUnderPointer(ornate: CogniteOrnate): Konva.Node | undefined {
  const pointer = ornate.stage.getPointerPosition();
  if (!pointer) return undefined;
  const point = { x: pointer.x, y: pointer.y, width: 0, height: 0 };
  const slop = MIN_HIT_SCREEN_PX / 2;
  const shapes = ornate.layers.main.find((node: Konva.Node) => node.getType() === "Shape");
  for (let i = shapes.length - 1; i >= 0; i--) {
    const shape = shapes[i] as Konva.Shape;
    if (!shape.isVisible() || !shape.isListening() || isUserHidden(shape)) continue;
    if (shape.attrs.preventSerialize && !shape.attrs.forceSelectGroup) continue;
    const box = shape.getClientRect();
    const near = {
      x: box.x - slop,
      y: box.y - slop,
      width: box.width + 2 * slop,
      height: box.height + 2 * slop,
    };
    if (!Konva.Util.haveIntersection(near, point) || !shape.intersects(pointer)) continue;
    return selectableFor(ornate, shape);
  }
  return undefined;
}

/**
 * The item a click on `node` selects, the way a left click does: the node itself when it is an
 * item (`type`), its sheet or group for a part that selects its group (`forceSelectGroup`, such as
 * a sheet's image, which is never saved), else nothing.
 */
export function selectableFor(ornate: CogniteOrnate, node: Konva.Node): Konva.Node | undefined {
  const attrs = node.attrs ?? {};
  if (attrs.unselectable === true) return undefined;
  // Canvas chrome (frames, handles) is never saved and never selected, unless it stands in for its group.
  if (attrs.preventSerialize && attrs.forceSelectGroup !== true) return undefined;
  if (attrs.type) return node;
  const groupId = attrs.groupId;
  if (typeof groupId === "string" && groupId) {
    const group = ornate.getNodeById(groupId);
    if (group && group.attrs?.unselectable !== true) return group;
  }
  return undefined;
}
