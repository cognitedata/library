/* eslint-disable no-unsafe-optional-chaining */
import type Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { v4 as uuid } from "uuid";

import type { Tool, ToolNodeStyle, ToolType } from "..";
import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { Rect } from "../../shapes";
import { getDefaultFillWithOpacity } from "../../utils/colors";
import {
  boxFromCorners,
  discardDrawnNode,
  isTooSmallToKeep,
  minDrawnSide,
  selectDrawnNode,
} from "../draw-utils";

export class RectTool implements Tool {
  cursor = "crosshair";
  name: ToolType = "RECT";
  newRect: Rect | null = null;
  group: Konva.Group | null = null;
  ornate: CogniteOrnate;
  isDrawing = false;
  private origin: { x: number; y: number } | null = null;
  style?: ToolNodeStyle | undefined;

  constructor(instance: CogniteOrnate) {
    this.ornate = instance;
  }

  onMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    this.isDrawing = true;
    const groupId = e.target.attrs?.groupId;

    this.group = this.ornate.stage.findOne(`#${groupId}`) as Konva.Group;

    const pos = this.ornate.stage.getRelativePointerPosition();
    if (!pos) return;
    const { x, y } = pos;
    this.origin = { x, y };
    this.newRect = new Rect({
      id: uuid(),
      x,
      y,
      width: 1,
      height: 1,
      userGenerated: true,
      type: "RECT",
      name: "drawing",
      fill: this.ornate.style?.fill || getDefaultFillWithOpacity(),
      stroke: this.ornate.style?.stroke || "rgba(0, 0, 0, 0)",
      strokeWidth: this.ornate.style?.strokeWidth ?? 8,
      groupId,
    });

    // A resize leaves scale on the node; fold it back into width/height.
    const drawn = this.newRect.shape;
    drawn.on("transformend", () => {
      const width = drawn.width() * drawn.scaleX();
      const height = drawn.height() * drawn.scaleY();
      drawn.width(width);
      drawn.height(height);
      drawn.scaleX(1);
      drawn.scaleY(1);
    });

    this.ornate.addShape([this.newRect]);
  };

  onMouseMove = (e?: KonvaEventObject<MouseEvent>) => {
    if (!this.newRect) {
      return;
    }
    if (this.isDrawing) {
      const pos = this.ornate.stage.getRelativePointerPosition();
      if (!pos) return;

      // Same as dragging a resize handle: the pressed corner stays put, the opposite corner
      // follows the pointer (Shift keeps it square).
      const origin = this.origin ?? { x: this.newRect.shape.x(), y: this.newRect.shape.y() };
      const box = boxFromCorners(origin, pos, e?.evt?.shiftKey === true, minDrawnSide(this.ornate));
      this.newRect.shape.position({ x: box.x, y: box.y });
      this.newRect.shape.size({ width: box.width, height: box.height });
    }
  };

  onMouseUp = () => {
    const wasDrawing = this.isDrawing;
    this.isDrawing = false;
    if (wasDrawing && this.newRect && this.origin) {
      const { shape } = this.newRect;
      if (isTooSmallToKeep(this.ornate, shape.width(), shape.height())) {
        // An accidental click: no shape, no save, no undo step.
        discardDrawnNode(this.ornate, shape);
        this.newRect = null;
        this.origin = null;
        return;
      }
    }
    this.origin = null;
    if (!wasDrawing || !this.newRect) return;
    this.ornate.emitSaveEvent({ history: HISTORY_LABELS.drawRect });
    selectDrawnNode(this.ornate, this.newRect.shape);
  };

  /** Esc while dragging out a rect: drop it. */
  cancelDrawing = () => {
    if (this.isDrawing && this.newRect) discardDrawnNode(this.ornate, this.newRect.shape);
    this.newRect = null;
    this.origin = null;
    this.isDrawing = false;
  };
}
