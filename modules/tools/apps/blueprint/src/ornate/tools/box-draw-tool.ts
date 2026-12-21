import type Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { v4 as uuid } from "uuid";

import type { Tool, ToolNodeStyle, ToolType } from ".";
import type { CogniteOrnate } from "../ornate";
import type { Shape } from "../shapes";
import type { OrnateShapeConfig } from "../shapes/types";
import { getDefaultFillWithOpacity } from "../utils/colors";
import { boxFromCorners, discardDrawnNode, isTooSmallToKeep, selectDrawnNode } from "./draw-utils";

export interface DrawnBox {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface DrawnShapeBaseConfig {
  id: string;
  x: number;
  y: number;
  width: number;
  height: number;
  userGenerated: true;
  name: string;
  fill: string;
  stroke: string;
  strokeWidth: number;
  groupId: string | undefined;
}

export abstract class BoxDrawTool<TShape extends Shape<OrnateShapeConfig>> implements Tool {
  cursor = "crosshair";
  abstract name: ToolType;
  protected abstract historyLabel: string;
  protected activeShape: TShape | null = null;
  group: Konva.Group | null = null;
  ornate: CogniteOrnate;
  isDrawing = false;
  private origin: { x: number; y: number } | null = null;
  style?: ToolNodeStyle | undefined;

  constructor(instance: CogniteOrnate) {
    this.ornate = instance;
  }

  protected abstract createShape(base: DrawnShapeBaseConfig): TShape;
  protected abstract isSquare(e?: KonvaEventObject<MouseEvent>): boolean;
  protected abstract applyBox(shape: TShape, box: DrawnBox): void;

  protected getMinSide(): number | undefined {
    return undefined;
  }

  onMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    this.isDrawing = true;
    const groupId = e.target.attrs?.groupId;
    this.group = this.ornate.stage.findOne(`#${groupId}`) as Konva.Group;

    const pos = this.ornate.stage.getRelativePointerPosition();
    if (!pos) return;
    const { x, y } = pos;
    this.origin = { x, y };
    this.activeShape = this.createShape({
      id: uuid(),
      x,
      y,
      width: 1,
      height: 1,
      userGenerated: true,
      name: "drawing",
      fill: this.ornate.style?.fill || getDefaultFillWithOpacity(),
      stroke: this.ornate.style?.stroke || "rgba(0, 0, 0, 0)",
      strokeWidth: this.ornate.style?.strokeWidth ?? 8,
      groupId,
    });
    this.ornate.addShape([this.activeShape]);
  };

  onMouseMove = (e?: KonvaEventObject<MouseEvent>) => {
    if (!this.activeShape || !this.isDrawing) return;
    const pos = this.ornate.stage.getRelativePointerPosition();
    if (!pos) return;

    const origin = this.origin ?? {
      x: this.activeShape.shape.x(),
      y: this.activeShape.shape.y(),
    };
    const box = boxFromCorners(origin, pos, this.isSquare(e), this.getMinSide());
    this.applyBox(this.activeShape, box);
  };

  onMouseUp = () => {
    const wasDrawing = this.isDrawing;
    this.isDrawing = false;
    if (wasDrawing && this.activeShape && this.origin) {
      const { shape } = this.activeShape;
      if (isTooSmallToKeep(this.ornate, shape.width(), shape.height())) {
        discardDrawnNode(this.ornate, shape);
        this.activeShape = null;
        this.origin = null;
        return;
      }
    }
    this.origin = null;
    if (!wasDrawing || !this.activeShape) return;
    this.ornate.emitSaveEvent({ history: this.historyLabel });
    selectDrawnNode(this.ornate, this.activeShape.shape);
  };

  cancelDrawing = () => {
    if (this.isDrawing && this.activeShape) {
      discardDrawnNode(this.ornate, this.activeShape.shape);
    }
    this.activeShape = null;
    this.origin = null;
    this.isDrawing = false;
  };
}
