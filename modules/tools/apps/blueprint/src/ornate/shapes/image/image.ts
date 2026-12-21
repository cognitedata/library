import Konva from "konva";
import type { ImageConfig } from "konva/lib/shapes/Image";

import type { OrnateShapeConfig } from "..";
import { Shape } from "..";

export type OrnateImageConfig = OrnateShapeConfig &
  Omit<ImageConfig, "image"> & {
    imageURL: string;
  };

export function createImage(config: OrnateImageConfig): Konva.Image {
  const shape = new Konva.Image({
    ...config,
    image: undefined,
    type: "IMAGE",
  });
  Konva.Image.fromURL(config.imageURL, (node: Konva.Shape) => {
    shape.setAttrs({
      ...node.attrs,
      ...config,
    });
  });
  return shape;
}

export class Image extends Shape<OrnateImageConfig> {
  constructor(config: OrnateImageConfig) {
    super(config, createImage(config));
  }
}
