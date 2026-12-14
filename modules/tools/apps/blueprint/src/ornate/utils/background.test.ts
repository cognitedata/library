import Konva from "konva";
import { describe, expect, it } from "vitest";

import { renderBackgroundIntoLayer } from "./background";

describe("renderBackgroundIntoLayer", () => {
  it("does not throw when scheduling background image load", () => {
    const layer = new Konva.Layer();
    expect(() => renderBackgroundIntoLayer(layer)).not.toThrow();
  });
});
