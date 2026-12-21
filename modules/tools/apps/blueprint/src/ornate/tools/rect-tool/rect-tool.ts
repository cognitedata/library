import type { KonvaEventObject } from "konva/lib/Node";

import type { ToolType } from "..";
import { HISTORY_LABELS } from "../../history/labels";
import { Rect } from "../../shapes";
import { BoxDrawTool, type DrawnBox, type DrawnShapeBaseConfig } from "../box-draw-tool";
import { minDrawnSide } from "../draw-utils";

export class RectTool extends BoxDrawTool<Rect> {
  name: ToolType = "RECT";
  protected historyLabel = HISTORY_LABELS.drawRect;

  protected createShape(base: DrawnShapeBaseConfig): Rect {
    const rect = new Rect({ ...base, type: "RECT" });
    const drawn = rect.shape;
    drawn.on("transformend", () => {
      drawn.width(drawn.width() * drawn.scaleX());
      drawn.height(drawn.height() * drawn.scaleY());
      drawn.scaleX(1);
      drawn.scaleY(1);
    });
    return rect;
  }

  protected isSquare(e?: KonvaEventObject<MouseEvent>): boolean {
    return e?.evt?.shiftKey === true;
  }

  protected override getMinSide(): number {
    return minDrawnSide(this.ornate);
  }

  protected applyBox(rect: Rect, box: DrawnBox): void {
    rect.shape.position({ x: box.x, y: box.y });
    rect.shape.size({ width: box.width, height: box.height });
  }
}
