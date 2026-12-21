import Konva from "konva";
import { v4 as uuid } from "uuid";

import type { OrnateShapeConfig } from "./types";

export function initShape<T extends Konva.Shape | Konva.Group>(
  shape: T,
  config: OrnateShapeConfig
): T {
  if (config.onClick) {
    shape.on("click", config.onClick);
  }
  shape.id(config.id || uuid());
  return shape;
}

export class Shape<T extends OrnateShapeConfig> {
  public shape: Konva.Shape | Konva.Group;
  public config: T;

  constructor(config: T, shape?: Konva.Shape | Konva.Group) {
    this.config = config;
    this.shape = shape ?? new Konva.Shape();
    this.init();
  }

  public init = () => {
    initShape(this.shape, this.config);
  };
}
