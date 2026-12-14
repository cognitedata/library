import Konva from "konva";
import { beforeEach, describe, expect, it } from "vitest";

import { LOCKED_REASON } from "../lock/frozen";

import {
  arrangeNodes,
  destroyDecorationsForHosts,
  getArrangeAvailability,
  placeDecorationAboveHost,
  serializableChildren,
  syncDecorations,
} from "./arrange";

type Rect = { x: number; y: number; w?: number; h?: number };

function rect(id: string, r: Rect, attrs: Record<string, unknown> = {}) {
  return new Konva.Rect({
    id,
    type: "RECT",
    x: r.x,
    y: r.y,
    width: r.w ?? 100,
    height: r.h ?? 100,
    ...attrs,
  });
}

function doc(id: string, r: Rect, attrs: Record<string, unknown> = {}) {
  const g = new Konva.Group({
    id,
    type: "FILE_URL",
    x: r.x,
    y: r.y,
    width: r.w ?? 500,
    height: r.h ?? 500,
    ...attrs,
  });
  return g;
}

describe("arrange", () => {
  let layer: Konva.Layer;
  const ornate = () => ({ layers: { main: layer } }) as never;
  const ids = () => serializableChildren(layer).map((n) => n.id());
  const node = (id: string) => layer.findOne((n: Konva.Node) => n.id() === id) as Konva.Node;

  beforeEach(() => {
    layer = new Konva.Layer();
  });

  describe("standalone shapes (overlap-aware stepping)", () => {
    it("steps forward past the next overlapping shape only", () => {
      // a overlaps c, not b. Order: a, b, c, d.
      layer.add(
        rect("a", { x: 0, y: 0 }),
        rect("b", { x: 1000, y: 0 }),
        rect("c", { x: 50, y: 50 }),
        rect("d", { x: 60, y: 60 })
      );
      arrangeNodes(ornate(), [node("a")], "forward");
      // a jumps just above c (skipping the non-overlapping b); d is still above.
      expect(ids()).toEqual(["b", "c", "a", "d"]);
    });

    it("steps backward past the next overlapping shape only", () => {
      layer.add(
        rect("a", { x: 0, y: 0 }),
        rect("b", { x: 1000, y: 0 }),
        rect("c", { x: 50, y: 50 }),
        rect("d", { x: 60, y: 60 })
      );
      arrangeNodes(ornate(), [node("d")], "backward");
      expect(ids()).toEqual(["a", "b", "d", "c"]);
    });

    it("is a no-op with a reason when nothing overlaps", () => {
      layer.add(rect("a", { x: 0, y: 0 }), rect("b", { x: 1000, y: 0 }));
      expect(arrangeNodes(ornate(), [node("a")], "forward")).toEqual({
        changed: false,
        reason: "Nothing overlapping in front",
      });
      expect(ids()).toEqual(["a", "b"]);
    });

    it("front / back go to the ends of the scope", () => {
      layer.add(
        rect("a", { x: 0, y: 0 }),
        rect("b", { x: 1000, y: 0 }),
        rect("c", { x: 2000, y: 0 })
      );
      arrangeNodes(ornate(), [node("a")], "front");
      expect(ids()).toEqual(["b", "c", "a"]);
      arrangeNodes(ornate(), [node("c")], "back");
      expect(ids()).toEqual(["c", "b", "a"]);
    });

    it("reports already-at-front / already-at-back", () => {
      layer.add(rect("a", { x: 0, y: 0 }), rect("b", { x: 0, y: 0 }));
      expect(getArrangeAvailability(ornate(), [node("b")], "front")).toEqual({
        enabled: false,
        reason: "Already at the front",
      });
      expect(getArrangeAvailability(ornate(), [node("a")], "back")).toEqual({
        enabled: false,
        reason: "Already at the back",
      });
      expect(getArrangeAvailability(ornate(), [node("a")], "front")).toEqual({
        enabled: true,
      });
    });

    it("moves a multi-selection as a block and keeps relative order", () => {
      layer.add(
        rect("a", { x: 0, y: 0 }),
        rect("b", { x: 0, y: 0 }),
        rect("c", { x: 0, y: 0 }),
        rect("d", { x: 0, y: 0 })
      );
      arrangeNodes(ornate(), [node("a"), node("c")], "front");
      expect(ids()).toEqual(["b", "d", "a", "c"]);
    });
  });

  describe("documents and their overlays", () => {
    function setup() {
      layer.add(
        doc("docA", { x: 0, y: 0 }),
        doc("docB", { x: 1000, y: 0 }),
        rect("annA1", { x: 10, y: 10, w: 30, h: 30 }, { parentFileId: "docA" }),
        rect("annB1", { x: 1010, y: 10, w: 30, h: 30 }, { parentFileId: "docB" }),
        rect("annA2", { x: 20, y: 20, w: 30, h: 30 }, { parentFileId: "docA" }),
        rect("free", { x: 5000, y: 0 })
      );
    }

    it("arranging a document moves its whole unit, members keep relative order", () => {
      setup();
      arrangeNodes(ornate(), [node("docA")], "front");
      expect(ids()).toEqual(["docB", "annB1", "free", "docA", "annA1", "annA2"]);
    });

    it("does not regroup anything it is not arranging", () => {
      setup();
      arrangeNodes(ornate(), [node("free")], "back");
      expect(ids()).toEqual(["free", "docA", "docB", "annA1", "annB1", "annA2"]);
    });

    it("overlays are arranged inside their band and never below their document", () => {
      setup();
      arrangeNodes(ornate(), [node("annA2")], "back");
      expect(ids()).toEqual(["docA", "docB", "annA2", "annA1", "annB1", "free"]);
    });

    it("overlay front stays within the band", () => {
      setup();
      arrangeNodes(ornate(), [node("annA1")], "front");
      const order = ids();
      expect(order.indexOf("annA1")).toBe(order.indexOf("annA2") + 1);
    });

    it("an only-child overlay has nothing to arrange", () => {
      setup();
      const result = arrangeNodes(ornate(), [node("annB1")], "front");
      expect(result.changed).toBe(false);
    });

    it("moves the tool wrapper group (shares the document id) with its document", () => {
      layer.add(
        doc("docA", { x: 0, y: 0 }),
        new Konva.Group({ id: "docA", type: "GROUP" }),
        rect("free", { x: 5000, y: 0 })
      );
      arrangeNodes(ornate(), [node("free")], "back");
      expect(ids()).toEqual(["free", "docA", "docA"]);
      arrangeNodes(ornate(), [layer.getChildren()[1]], "front");
      expect(layer.getChildren().map((c) => c.attrs.type)).toEqual(["RECT", "FILE_URL", "GROUP"]);
    });

    it("steps a document forward past an overlapping document unit", () => {
      layer.add(
        doc("docA", { x: 0, y: 0 }),
        doc("docB", { x: 200, y: 200 }),
        doc("docC", { x: 5000, y: 0 })
      );
      arrangeNodes(ornate(), [node("docA")], "forward");
      expect(ids()).toEqual(["docB", "docA", "docC"]);
    });
  });

  describe("locked units are frozen", () => {
    it("never moves a locked node, even when selected with unlocked ones", () => {
      layer.add(
        rect("a", { x: 0, y: 0 }, { locked: true }),
        rect("b", { x: 0, y: 0 }),
        rect("c", { x: 0, y: 0 })
      );
      arrangeNodes(ornate(), [node("a"), node("b")], "front");
      expect(ids()).toEqual(["a", "c", "b"]);
    });

    it("treats overlays of a locked document as frozen", () => {
      layer.add(
        doc("docA", { x: 0, y: 0 }, { locked: true }),
        rect("annA", { x: 0, y: 0, w: 10, h: 10 }, { parentFileId: "docA" }),
        rect("annA2", { x: 0, y: 0, w: 10, h: 10 }, { parentFileId: "docA" })
      );
      const availability = getArrangeAvailability(ornate(), [node("annA")], "front");
      expect(availability).toEqual({ enabled: false, reason: LOCKED_REASON });
    });
  });

  describe("decorations", () => {
    it("re-syncs non-serialized decorations directly above their host", () => {
      const tint = new Konva.Rect({
        id: "tint",
        preventSerialize: true,
        decorationOf: "host",
        decorationRank: 0,
      });
      const text = new Konva.Text({
        id: "txt",
        preventSerialize: true,
        decorationOf: "host",
        decorationRank: 1,
      });
      layer.add(rect("host", { x: 0, y: 0 }), tint, text, rect("other", { x: 0, y: 0 }));
      arrangeNodes(ornate(), [node("host")], "front");
      expect(layer.getChildren().map((c) => c.id())).toEqual(["other", "host", "tint", "txt"]);
    });

    it("syncDecorations repairs decorations stranded away from their host", () => {
      const text = new Konva.Text({
        id: "txt",
        preventSerialize: true,
        decorationOf: "host",
        decorationRank: 1,
      });
      layer.add(rect("host", { x: 0, y: 0 }), rect("other", { x: 0, y: 0 }), text);
      syncDecorations(layer);
      expect(layer.getChildren().map((c) => c.id())).toEqual(["host", "txt", "other"]);
    });
  });

  describe("destroyDecorationsForHosts", () => {
    const tintFor = (hostId: string) =>
      new Konva.Rect({
        id: `ts-rule-tint-${hostId}`,
        preventSerialize: true,
        decorationOf: hostId,
        decorationRank: 0,
      });

    const stageWith = (...nodes: Konva.Node[]) => {
      const stage = new Konva.Stage({
        container: document.createElement("div"),
        width: 100,
        height: 100,
      });
      stage.add(layer);
      layer.add(...(nodes as Konva.Shape[]));
      return stage;
    };

    it("destroys the decorations of a removed host and keeps the others", () => {
      const stage = stageWith(
        rect("a", { x: 0, y: 0 }),
        tintFor("a"),
        rect("b", { x: 0, y: 0 }),
        tintFor("b")
      );
      const count = destroyDecorationsForHosts({ stage }, [node("a")]);
      expect(count).toBe(1);
      expect(layer.getChildren().map((c) => c.id())).toEqual(["a", "b", "ts-rule-tint-b"]);
    });

    it("destroys decorations of shapes nested inside a removed document group", () => {
      const group = doc("doc", { x: 0, y: 0 });
      group.add(rect("nested", { x: 0, y: 0 }));
      const stage = stageWith(group, tintFor("nested"));
      destroyDecorationsForHosts({ stage }, [group]);
      expect(layer.getChildren().map((c) => c.id())).toEqual(["doc"]);
    });

    it("is a no-op without a stage or removed nodes", () => {
      expect(
        destroyDecorationsForHosts({ stage: undefined as never }, [rect("a", { x: 0, y: 0 })])
      ).toBe(0);
      const stage = stageWith(tintFor("a"));
      expect(destroyDecorationsForHosts({ stage }, [])).toBe(0);
      expect(layer.getChildren()).toHaveLength(1);
    });
  });

  describe("placeDecorationAboveHost", () => {
    const deco = (id: string, hostId: string, rank: number) =>
      new Konva.Text({
        id,
        decorationOf: hostId,
        decorationRank: rank,
        preventSerialize: true,
      } as never);

    it("moves the text from the layer top to directly above its host", () => {
      const layer = new Konva.Layer();
      const host = rect("host", { x: 0, y: 0 });
      const other = rect("other", { x: 500, y: 0 });
      const txt = deco("txt", "host", 1);
      layer.add(host, other, txt);
      placeDecorationAboveHost(txt, host);
      expect(layer.getChildren().map((c) => c.id())).toEqual(["host", "txt", "other"]);
    });

    it("stays above a lower-ranked tint on the same host", () => {
      const layer = new Konva.Layer();
      const host = rect("host", { x: 0, y: 0 });
      const tint = deco("tint", "host", 0);
      const other = rect("other", { x: 500, y: 0 });
      const txt = deco("txt", "host", 1);
      layer.add(host, tint, other, txt);
      placeDecorationAboveHost(txt, host);
      expect(layer.getChildren().map((c) => c.id())).toEqual(["host", "tint", "txt", "other"]);
    });

    it("pulls a decoration that sits below its host up above it", () => {
      const layer = new Konva.Layer();
      const txt = deco("txt", "host", 1);
      const host = rect("host", { x: 0, y: 0 });
      const other = rect("other", { x: 500, y: 0 });
      layer.add(txt, host, other);
      placeDecorationAboveHost(txt, host);
      expect(layer.getChildren().map((c) => c.id())).toEqual(["host", "txt", "other"]);
    });
  });
});
