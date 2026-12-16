import Konva from "konva";
import type { CircleConfig } from "konva/lib/shapes/Circle";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";

export type OrnateCircleConfig = OrnateShapeConfig & CircleConfig;

export class Circle extends Shape<OrnateCircleConfig> {
  constructor(config: OrnateCircleConfig) {
    super(config);
    this.shape = new Konva.Circle({
      ...config,
      type: "CIRCLE",
    });
    this.init();
  }
}
