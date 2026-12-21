import Konva from "konva";
import type { LineConfig } from "konva/lib/shapes/Line";
import { v4 as uuid } from "uuid";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";
import { installMinHitArea } from "../min-hit-area";

export type OrnateLineConfig = OrnateShapeConfig & LineConfig;

export function createLine(config: OrnateLineConfig): Konva.Line {
  const line = new Konva.Line({
    ...config,
    id: config.id || uuid(),
    type: "LINE",
  });
  installMinHitArea(line);
  return line;
}

export class Line extends Shape<OrnateLineConfig> {
  override shape: Konva.Line;
  constructor(config: OrnateLineConfig) {
    const line = createLine(config);
    super(config, line);
    this.shape = line;
  }
}
