import Konva from "konva";
import { afterEach, describe, expect, it, vi } from "vitest";

import { setZIndexClamped } from "./z-index";

describe("setZIndexClamped", () => {
  afterEach(() => vi.restoreAllMocks());

  const setup = (n: number) => {
    const group = new Konva.Group();
    const nodes = Array.from({ length: n }, (_, i) => new Konva.Rect({ id: `r${i}` }));
    for (const node of nodes) group.add(node);
    return { group, nodes };
  };

  it("moves a node to the requested slot", () => {
    const { group, nodes } = setup(3);
    setZIndexClamped(nodes[0], 1);
    expect(group.getChildren().map((c) => c.id())).toEqual(["r1", "r0", "r2"]);
  });

  it("puts a node on top without a Konva warning when the slot is past the end", () => {
    const warn = vi.spyOn(Konva.Util, "warn").mockImplementation(() => undefined);
    const { group, nodes } = setup(2);
    setZIndexClamped(nodes[0], 5);
    expect(group.getChildren().map((c) => c.id())).toEqual(["r1", "r0"]);
    expect(warn).not.toHaveBeenCalled();
    // Contrast: the raw call is what logs the warning.
    nodes[1].zIndex(9);
    expect(warn).toHaveBeenCalled();
  });

  it("ignores a node without a parent", () => {
    expect(() => setZIndexClamped(new Konva.Rect(), 3)).not.toThrow();
  });
});
