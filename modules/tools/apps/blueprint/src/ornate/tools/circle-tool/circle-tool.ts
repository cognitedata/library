import type { ToolType } from "..";
import { HISTORY_LABELS } from "../../history/labels";
import { Circle } from "../../shapes";
import { BoxDrawTool, type DrawnBox, type DrawnShapeBaseConfig } from "../box-draw-tool";

export class CircleTool extends BoxDrawTool<Circle> {
  name: ToolType = "CIRCLE";
  protected historyLabel = HISTORY_LABELS.drawCircle;

  protected createShape(base: DrawnShapeBaseConfig): Circle {
    return new Circle({ ...base, type: "CIRCLE" });
  }

  protected isSquare(): boolean {
    return true;
  }

  protected applyBox(circle: Circle, box: DrawnBox): void {
    const { shape } = circle;
    shape.position({ x: box.x + box.width / 2, y: box.y + box.height / 2 });
    shape.width(box.width);
    shape.height(box.height);
  }
}
