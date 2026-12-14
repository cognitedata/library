import Konva from "konva";
import { beforeEach, describe, expect, it } from "vitest";

import { arrangeNodes } from "./arrange";
import { serializableChildren } from "./stack-utils";
import {
  Z_ORDER_ATTR,
  assignZOrderKeys,
  getZOrder,
  hasStampedZOrder,
  longestIncreasingSubsequence,
  sortContainerByZOrder,
  sortSiblingsByZOrderAttr,
} from "./z-order";

const rect = (id: string, x = 0, attrs: Record<string, unknown> = {}) =>
  new Konva.Rect({ id, type: "RECT", x, y: 0, width: 100, height: 100, ...attrs });

describe("z-order", () => {
  let layer: Konva.Layer;
  const ornate = () => ({ layers: { main: layer } }) as never;
  const ids = () => serializableChildren(layer).map((n) => n.id());
  const node = (id: string) => layer.findOne((n: Konva.Node) => n.id() === id) as Konva.Node;

  beforeEach(() => {
    layer = new Konva.Layer();
  });

  it("finds a longest increasing subsequence of defined keys", () => {
    const lis = longestIncreasingSubsequence([1, 2, undefined, 0, 3, 4]);
    expect([...lis].sort()).toEqual([0, 1, 4, 5]);
  });

  it("legacy containers have no keys and are never stamped by loading or sorting", () => {
    layer.add(rect("a"), rect("b"), rect("c"));
    expect(hasStampedZOrder(layer)).toBe(false);
    expect(sortContainerByZOrder(layer)).toBe(false);
    expect(ids()).toEqual(["a", "b", "c"]);
    expect(layer.getChildren().every((n) => getZOrder(n) === undefined)).toBe(true);
  });

  it("the first arrange stamps the current order as-is and only moves the arranged item", () => {
    layer.add(rect("a"), rect("b"), rect("c"), rect("d"));
    arrangeNodes(ornate(), [node("a")], "front");
    expect(ids()).toEqual(["b", "c", "d", "a"]);
    // Everything else keeps its stamped as-is key; only `a` got a new (higher) key.
    expect(getZOrder(node("b"))).toBe(2 * 1024);
    expect(getZOrder(node("c"))).toBe(3 * 1024);
    expect(getZOrder(node("d"))).toBe(4 * 1024);
    expect(getZOrder(node("a"))).toBeGreaterThan(4 * 1024);
  });

  it("later arranges only change keys of the nodes that moved (LIS)", () => {
    layer.add(rect("a"), rect("b"), rect("c"), rect("d"));
    arrangeNodes(ornate(), [node("a")], "front"); // b c d a
    const before = new Map(layer.getChildren().map((n) => [n.id(), getZOrder(n)]));
    arrangeNodes(ornate(), [node("d")], "back"); // d b c a
    const changed = layer
      .getChildren()
      .filter((n) => getZOrder(n) !== before.get(n.id()))
      .map((n) => n.id());
    expect(changed).toEqual(["d"]);
    expect(getZOrder(node("d"))).toBeLessThan(getZOrder(node("b")) as number);
  });

  it("sorting by key reproduces the arranged order after a reload", () => {
    layer.add(rect("a"), rect("b"), rect("c"));
    arrangeNodes(ornate(), [node("a")], "front");
    arrangeNodes(ornate(), [node("c")], "back");
    const expected = ids();

    // Simulate a reload: same nodes re-added in the original (files-first / saved) order.
    const attrsById = new Map(layer.getChildren().map((n) => [n.id(), { ...n.attrs }]));
    const fresh = new Konva.Layer();
    for (const id of ["a", "b", "c"]) fresh.add(new Konva.Rect(attrsById.get(id)));
    expect(sortContainerByZOrder(fresh)).toBe(true);
    expect(serializableChildren(fresh).map((n) => n.id())).toEqual(expected);
  });

  it("keeps un-keyed (newer) nodes above keyed ones in their current order", () => {
    const fresh = new Konva.Layer();
    fresh.add(
      rect("new1"),
      rect("k2", 0, { [Z_ORDER_ATTR]: 2048 }),
      rect("new2"),
      rect("k1", 0, { [Z_ORDER_ATTR]: 1024 })
    );
    sortContainerByZOrder(fresh);
    expect(serializableChildren(fresh).map((n) => n.id())).toEqual(["k1", "k2", "new1", "new2"]);
  });

  it("renormalizes when the gap between neighbours runs out", () => {
    const a = rect("a", 0, { [Z_ORDER_ATTR]: 1 });
    const b = rect("b", 0, { [Z_ORDER_ATTR]: 1 + 1e-9 });
    const x = rect("x");
    const changes = assignZOrderKeys([a, x, b]);
    // Every node gets a clean spaced key.
    expect(changes.get(a)).toBe(1024);
    expect(changes.get(x)).toBe(2048);
    expect(changes.get(b)).toBe(3072);
  });

  it("locked nodes never get a key change from other arranges", () => {
    layer.add(rect("a", 0, { locked: true }), rect("b"), rect("c"));
    arrangeNodes(ornate(), [node("b")], "front");
    // a is the unmoved one and keeps its as-is key.
    expect(getZOrder(node("a"))).toBe(1024);
  });

  describe("sortSiblingsByZOrderAttr", () => {
    const item = (id: string, zOrder?: number) => ({
      id,
      attrs: zOrder === undefined ? {} : { zOrder },
    });

    it("returns legacy data (no keys) untouched, same reference", () => {
      const items = [item("b"), item("a"), item("c")];
      expect(sortSiblingsByZOrderAttr(items)).toBe(items);
    });

    it("sorts keyed items ascending and keeps un-keyed ones above, in order", () => {
      const items = [item("u1"), item("k3", 3), item("k1", 1), item("u2"), item("k2", 2)];
      expect(sortSiblingsByZOrderAttr(items).map((i) => i.id)).toEqual([
        "k1",
        "k2",
        "k3",
        "u1",
        "u2",
      ]);
    });
  });
});
