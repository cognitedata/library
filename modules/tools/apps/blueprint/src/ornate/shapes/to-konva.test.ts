import type { OrnateShapeConfig } from "@/ornate";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { toKonva } from "@/ornate/shapes/to-konva";
import Konva from "konva";
import { describe, expect, it } from "vitest";

function shape(
  id: string,
  type: OrnateShapeConfig["type"],
  children: OrnateShapeObject[] = []
): OrnateShapeObject {
  return {
    attrs: { id, type, x: 0, y: 0, width: 4, height: 4 } as OrnateShapeConfig,
    className: "Shape",
    children,
  };
}

describe("toKonva", () => {
  it("creates a Konva.Rect for RECT shapes", () => {
    const k = toKonva(shape("r1", "RECT"));
    expect(k).toBeInstanceOf(Konva.Rect);
    expect(k.id()).toBe("r1");
  });

  it("nests GROUP children", () => {
    const k = toKonva(
      shape("g1", "GROUP", [shape("r1", "RECT"), shape("r2", "RECT")])
    ) as Konva.Group;
    expect(k).toBeInstanceOf(Konva.Group);
    expect(k.getChildren()).toHaveLength(2);
    expect(k.findOne("#r1")).toBeInstanceOf(Konva.Rect);
  });

  it("falls back to RECT for unknown shape types", () => {
    const k = toKonva(shape("x", "WEIRD_TYPE" as OrnateShapeConfig["type"]));
    expect(k).toBeInstanceOf(Konva.Rect);
  });

  it("repairs a saved rect size that would leave it invisible, nested ones included", () => {
    const flat = shape("flat", "RECT");
    flat.attrs = { ...flat.attrs, width: 328, height: 0 };
    const lost = shape("lost", "RECT");
    lost.attrs = { ...lost.attrs, width: Number.NaN };
    const group = toKonva(Object.freeze(shape("g", "GROUP", [flat, lost]))) as Konva.Group;
    const repairedFlat = group.findOne("#flat") as Konva.Rect;
    const repairedLost = group.findOne("#lost") as Konva.Rect;
    expect(repairedFlat.size()).toEqual({ width: 328, height: 1 });
    expect(repairedLost.width()).toBe(1);
    expect(flat.attrs.height).toBe(0);
  });

  it("drops a lock saved on a sheet's wrapper group, but keeps the locks of its items", () => {
    const item = shape("item", "RECT");
    item.attrs = { ...item.attrs, locked: true };
    const wrapper = shape("drawings-sheet", "GROUP", [item]);
    wrapper.attrs = { ...wrapper.attrs, wrapsFileId: "sheet", locked: true };
    const group = toKonva(wrapper) as Konva.Group;
    expect(group.getAttr("locked")).toBeUndefined();
    expect(group.findOne("#item")?.getAttr("locked")).toBe(true);
  });

  it("keeps a lock on a group that is not a sheet wrapper", () => {
    const plain = shape("g", "GROUP");
    plain.attrs = { ...plain.attrs, locked: true };
    expect((toKonva(plain) as Konva.Group).getAttr("locked")).toBe(true);
  });

  it("loads valid sizes exactly as saved", () => {
    const thin = shape("thin", "RECT");
    thin.attrs = { ...thin.attrs, width: 328, height: 8 };
    expect((toKonva(thin) as Konva.Rect).size()).toEqual({ width: 328, height: 8 });
  });
});
