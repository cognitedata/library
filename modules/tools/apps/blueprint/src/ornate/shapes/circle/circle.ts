import Konva from "konva";
import type { CircleConfig } from "konva/lib/shapes/Circle";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";

export type OrnateCircleConfig = OrnateShapeConfig & CircleConfig;

export function createCircle(config: OrnateCircleConfig): Konva.Circle {
  return new Konva.Circle({
    ...config,
    type: "CIRCLE",
  });
}

export class Circle extends Shape<OrnateCircleConfig> {
  constructor(config: OrnateCircleConfig) {
    super(config, createCircle(config));
  }
}
