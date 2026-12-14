import type Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { v4 as uuid } from "uuid";

import type { Tool, ToolNodeStyle, ToolType } from "..";
import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { Line } from "../../shapes";
import { discardDrawnNode, isTooSmallToKeep, selectDrawnNode } from "../draw-utils";

export class LineTool implements Tool {
  cursor = "crosshair";
  name: ToolType = "LINE";
  newLine: Line | null = null;
  ornate: CogniteOrnate;
  isToolUsingShapeSettings = true;
  isDrawing = false;
  isDragging = false;
  style?: ToolNodeStyle | undefined;

  constructor(instance: CogniteOrnate) {
    this.ornate = instance;
  }

  onMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    if (e.evt.button !== undefined && e.evt.button !== 0) return;

    if (this.isDrawing && this.newLine) {
      // Second click: places end point and commits, or discards if too small.
      const pos = this.ornate.stage.getRelativePointerPosition();
      if (!pos) return;
      let { x, y } = pos;
      const currPoints = this.newLine.shape.points();
      const startX = currPoints[0];
      const startY = currPoints[1];

      if (e.evt.shiftKey) {
        const isVertical = Math.abs(x - startX) < Math.abs(y - startY);
        if (isVertical) {
          x = startX;
        } else {
          y = startY;
        }
      }

      if (isTooSmallToKeep(this.ornate, x - startX, y - startY)) {
        this.cancelDrawing();
        return;
      }

      this.newLine.shape.points([startX, startY, x, y]);
      const finished = this.newLine.shape;
      this.commit(finished);
      return;
    }

    this.isDrawing = true;
    this.isDragging = true;

    // If we're over an item with a group attachment, add it there instead.
    const groupId = e.target.attrs?.type === "GROUP" ? e.target.id() : undefined;
    const group = groupId ? this.ornate.stage.findOne<Konva.Group>(`#${groupId}`) : undefined;

    const startPos = this.ornate.stage.getRelativePointerPosition();
    if (!startPos) {
      this.isDrawing = false;
      this.isDragging = false;
      return;
    }
    const { x: startX, y: startY } = startPos;

    this.newLine = new Line({
      id: uuid(),
      points: [startX, startY, startX, startY],
      userGenerated: true,
      name: "drawing",
      type: "LINE",
      stroke: this.ornate.style?.stroke || "rgba(0, 0, 0, 1)",
      strokeWidth: this.ornate.style?.strokeWidth || 8,
      groupId: group?.id(),
      preventSerialize: true,
    });

    this.ornate.addShape([this.newLine]);
  };

  onMouseMove = (e?: KonvaEventObject<MouseEvent>) => {
    if (!this.newLine) {
      return;
    }
    if (this.isDrawing) {
      const pos = this.ornate.stage.getRelativePointerPosition();
      if (!pos) return;
      const { x, y } = pos;
      const currPoints = this.newLine.shape.points();
      // If shift, draw straight
      if (e?.evt?.shiftKey) {
        const isVertical = Math.abs(x - currPoints[0]) < Math.abs(y - currPoints[1]);
        if (isVertical) {
          this.newLine.shape.points([currPoints[0], currPoints[1], currPoints[0], y]);
        } else {
          this.newLine.shape.points([currPoints[0], currPoints[1], x, currPoints[1]]);
        }
      } else {
        this.newLine.shape.points([currPoints[0], currPoints[1], x, y]);
      }
    }
  };

  onMouseUp = () => {
    if (!this.isDrawing || !this.newLine) return;

    if (this.isDragging) {
      this.isDragging = false;
      const [x1, y1, x2, y2] = this.newLine.shape.points();
      if (isTooSmallToKeep(this.ornate, x2 - x1, y2 - y1)) {
        // Accidental click / move < 4 screen px: stay in drawing mode awaiting end point.
        return;
      }
      // Drag >= 4 screen px: commit line.
      const finished = this.newLine.shape;
      this.commit(finished);
    }
  };

  private commit = (finished: Konva.Line) => {
    finished.setAttr("preventSerialize", undefined);
    this.newLine = null;
    this.isDrawing = false;
    this.isDragging = false;
    this.ornate.emitSaveEvent({ history: HISTORY_LABELS.drawLine });
    selectDrawnNode(this.ornate, finished);
  };

  finishDrawing = () => {
    if (!this.newLine) return;
    const [x1, y1, x2, y2] = this.newLine.shape.points();
    if (isTooSmallToKeep(this.ornate, x2 - x1, y2 - y1)) {
      this.cancelDrawing();
      return;
    }
    const finished = this.newLine.shape;
    this.commit(finished);
  };

  /** Esc while dragging or awaiting end point: drop it. */
  cancelDrawing = () => {
    if (this.newLine) discardDrawnNode(this.ornate, this.newLine.shape);
    this.newLine = null;
    this.isDrawing = false;
    this.isDragging = false;
  };

  onDestroy = () => {
    this.cancelDrawing();
  };
}
