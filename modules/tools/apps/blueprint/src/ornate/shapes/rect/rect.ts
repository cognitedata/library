import Konva from "konva";
import type { RectConfig } from "konva/lib/shapes/Rect";
import { v4 as uuid } from "uuid";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";
import { installMinHitArea } from "../min-hit-area";

export type OrnateRectConfig = OrnateShapeConfig & RectConfig;

export function createRect(config: OrnateRectConfig): Konva.Rect {
  const rect = new Konva.Rect({
    ...config,
    id: config.id || uuid(),
    type: "RECT",
  });
  installMinHitArea(rect);
  return rect;
}

export class Rect extends Shape<OrnateRectConfig> {
  constructor(config: OrnateRectConfig) {
    super(config, createRect(config));
  }
}
