import Konva from "konva";
import type { LineConfig } from "konva/lib/shapes/Line";
import { v4 as uuid } from "uuid";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";
import { installMinHitArea } from "../min-hit-area";

export type OrnateLineConfig = OrnateShapeConfig & LineConfig;

export class Line extends Shape<OrnateLineConfig> {
  shape: Konva.Line;
  constructor(config: OrnateLineConfig) {
    super(config);
    this.shape = new Konva.Line({
      ...config,
      id: config.id || uuid(),
      type: "LINE",
    });
    installMinHitArea(this.shape);
    this.init();
  }
}
