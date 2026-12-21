import Konva from "konva";
import { beforeEach, describe, expect, it } from "vitest";
import { arrangeNodes, serializableChildren } from "./arrange";

function rect(id: string, x: number, y: number) {
  return new Konva.Rect({ id, type: "RECT", x, y, width: 100, height: 100 });
}

describe("arrange", () => {
  let layer: Konva.Layer;
  const ornate = () => ({ layers: { main: layer } }) as never;
  const ids = () => serializableChildren(layer).map((n) => n.id());
  const node = (id: string) => layer.findOne((n: Konva.Node) => n.id() === id) as Konva.Node;

  beforeEach(() => {
    layer = new Konva.Layer();
  });

  it("steps forward and backward past the next overlapping shape only", () => {
    layer.add(rect("a", 0, 0), rect("b", 1000, 0), rect("c", 50, 50), rect("d", 60, 60));
    arrangeNodes(ornate(), [node("a")], "forward");
    expect(ids()).toEqual(["b", "c", "a", "d"]);

    arrangeNodes(ornate(), [node("d")], "backward");
    expect(ids()).toEqual(["b", "c", "d", "a"]);
  });

  it("is a no-op when nothing overlaps", () => {
    layer.add(rect("a", 0, 0), rect("b", 1000, 0));
    expect(arrangeNodes(ornate(), [node("a")], "forward").changed).toBe(false);
  });
});
