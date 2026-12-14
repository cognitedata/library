import type Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { v4 as uuid } from "uuid";

import type { Tool, ToolNodeStyle, ToolType } from "..";
import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { Line } from "../../shapes";
import { discardDrawnNode, selectDrawnNode, toScreenPx } from "../draw-utils";

/** Clicking within this many screen pixels of the last point finishes the path. */
export const PATH_FINISH_RADIUS_PX = 8;

export class PathTool implements Tool {
  cursor = "crosshair";
  name: ToolType = "PATH";
  newLine: Line | null = null;
  ornate: CogniteOrnate;
  isToolUsingShapeSettings = true;
  isDrawing = false;
  style?: ToolNodeStyle | undefined;

  constructor(instance: CogniteOrnate) {
    this.ornate = instance;
  }

  onMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    this.isDrawing = true;
    const startPos = this.ornate.stage.getRelativePointerPosition();
    if (!startPos) return;
    const { x: startX, y: startY } = startPos;
    if (!this.newLine) {
      // If we're over an item with a group attachment, add it there instead.
      const groupId = e.target.attrs?.type === "GROUP" ? e.target.id() : undefined;
      const group = groupId ? this.ornate.stage.findOne<Konva.Group>(`#${groupId}`) : undefined;
      this.newLine = new Line({
        id: uuid(),
        points: [startX, startY, startX, startY],
        userGenerated: true,
        name: "drawing",
        type: "LINE",
        stroke: this.ornate.style?.stroke || "rgba(0, 0, 0, 1)",
        strokeWidth: this.ornate.style?.strokeWidth || 8,
        groupId: group?.id(),
      });
      this.ornate.addShape([this.newLine]);
    } else {
      const currPoints = this.newLine.shape.points();
      // Clicking (or double-clicking) on the last placed point finishes the path.
      const lastX = currPoints[currPoints.length - 4];
      const lastY = currPoints[currPoints.length - 3];
      if (
        toScreenPx(this.ornate, Math.hypot(startX - lastX, startY - lastY)) <= PATH_FINISH_RADIUS_PX
      ) {
        this.finishDrawing();
        return;
      }
      this.newLine.shape.points([...currPoints, startX, startY]);
    }
  };

  onMouseMove = (e: KonvaEventObject<MouseEvent>) => {
    if (!this.newLine) {
      return;
    }
    if (this.isDrawing) {
      const pos = this.ornate.stage.getRelativePointerPosition();
      if (!pos) return;
      const { x, y } = pos;
      const nextPoints = [...this.newLine.shape.points()];
      // If shift, draw straight
      if (e.evt.shiftKey) {
        const isVertical =
          Math.abs(x - nextPoints[nextPoints.length - 4]) <
          Math.abs(y - nextPoints[nextPoints.length - 3]);

        if (isVertical) {
          nextPoints[nextPoints.length - 1] = y;
          nextPoints[nextPoints.length - 2] = nextPoints[nextPoints.length - 4];
        } else {
          nextPoints[nextPoints.length - 1] = nextPoints[nextPoints.length - 3];
          nextPoints[nextPoints.length - 2] = x;
        }
      } else {
        nextPoints[nextPoints.length - 1] = y;
        nextPoints[nextPoints.length - 2] = x;
      }

      this.newLine.shape.points(nextPoints);
    }
  };

  /** Number of placed points (the trailing preview point that follows the cursor is not one). */
  private placedPointCount(): number {
    return this.newLine ? this.newLine.shape.points().length / 2 - 1 : 0;
  }

  /**
   * Finish the path (double-click, Enter, a click on the last point, or switching tools). With
   * fewer than two placed points there is no path: it is discarded instead.
   */
  finishDrawing = () => {
    if (!this.newLine) return;
    if (this.placedPointCount() < 2) {
      this.cancelDrawing();
      return;
    }
    const points = this.newLine.shape.points();
    this.newLine.shape.points(points.slice(0, -2));
    const finished = this.newLine.shape;
    this.isDrawing = false;
    this.newLine = null;
    this.ornate.emitSaveEvent({ history: HISTORY_LABELS.drawPath });
    selectDrawnNode(this.ornate, finished);
  };

  /** Esc: drop the path being drawn, no save and no undo step. */
  cancelDrawing = () => {
    if (this.newLine) discardDrawnNode(this.ornate, this.newLine.shape);
    this.newLine = null;
    this.isDrawing = false;
  };

  onDblClick = () => {
    this.finishDrawing();
  };

  /** Switching tools mid-path keeps a real path and drops a stub. */
  onDestroy = () => {
    this.finishDrawing();
  };
}
