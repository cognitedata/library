/* eslint-disable no-unsafe-optional-chaining */
import type Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { v4 as uuid } from "uuid";

import type { Tool, ToolNodeStyle, ToolType } from "..";
import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { Circle } from "../../shapes";
import { getDefaultFillWithOpacity } from "../../utils/colors";
import { boxFromCorners, discardDrawnNode, isTooSmallToKeep, selectDrawnNode } from "../draw-utils";

export class CircleTool implements Tool {
  cursor = "crosshair";
  name: ToolType = "CIRCLE";
  newCircle: Circle | null = null;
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
    // If we're over an item with a group attachment, add it there instead.
    const groupId = e.target.attrs?.groupId;

    this.group = this.ornate.stage.findOne(`#${groupId}`) as Konva.Group;

    const pos = this.ornate.stage.getRelativePointerPosition();
    if (!pos) return;
    const { x, y } = pos;
    this.origin = { x, y };
    this.newCircle = new Circle({
      id: uuid(),
      x,
      y,
      width: 1,
      height: 1,
      userGenerated: true,
      type: "CIRCLE",
      name: "drawing",
      fill: this.ornate.style?.fill || getDefaultFillWithOpacity(),
      stroke: this.ornate.style?.stroke || "rgba(0, 0, 0, 0)",
      strokeWidth: this.ornate.style?.strokeWidth ?? 8,
      groupId,
    });

    this.ornate.addShape([this.newCircle]);
  };

  onMouseMove = () => {
    if (!this.newCircle) {
      return;
    }
    if (this.isDrawing) {
      const pos = this.ornate.stage.getRelativePointerPosition();
      if (!pos) return;
      const origin = this.origin ?? { x: this.newCircle.shape.x(), y: this.newCircle.shape.y() };
      // The circle fills a square box anchored at the pressed corner (the longer drag wins), so
      // the selection box and the circle agree.
      const box = boxFromCorners(origin, pos, true);
      this.setBox(box);
    }
  };

  onMouseUp = () => {
    const wasDrawing = this.isDrawing;
    this.isDrawing = false;
    if (wasDrawing && this.newCircle && this.origin) {
      const { shape } = this.newCircle;
      if (isTooSmallToKeep(this.ornate, shape.width(), shape.height())) {
        // An accidental click: no shape, no save, no undo step.
        discardDrawnNode(this.ornate, shape);
        this.newCircle = null;
        this.origin = null;
        return;
      }
    }
    this.origin = null;
    if (!wasDrawing || !this.newCircle) return;
    this.ornate.emitSaveEvent({ history: HISTORY_LABELS.drawCircle });
    selectDrawnNode(this.ornate, this.newCircle.shape);
  };

  /** Esc while dragging out a circle: drop it. */
  cancelDrawing = () => {
    if (this.isDrawing && this.newCircle) discardDrawnNode(this.ornate, this.newCircle.shape);
    this.newCircle = null;
    this.origin = null;
    this.isDrawing = false;
  };

  /** A Konva.Circle is positioned by its centre. */
  private setBox(box: { x: number; y: number; width: number; height: number }): void {
    if (!this.newCircle) return;
    const { shape } = this.newCircle;
    shape.position({ x: box.x + box.width / 2, y: box.y + box.height / 2 });
    shape.width(box.width);
    shape.height(box.height);
  }
}
