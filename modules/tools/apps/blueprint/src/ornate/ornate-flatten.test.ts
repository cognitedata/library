import type { OrnateShapeConfig } from "@/ornate";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";
import { describe, expect, it } from "vitest";

function node(
  id: string,
  type: OrnateShapeConfig["type"],
  children: OrnateShapeObject[] = []
): OrnateShapeObject {
  return {
    attrs: { id, type } as OrnateShapeConfig,
    className: "Shape",
    children,
  };
}

describe("flattenOrnateExport", () => {
  it("returns empty array for undefined input", () => {
    expect(flattenOrnateExport(undefined)).toEqual([]);
  });

  it("depth-first lists root then descendants", () => {
    const tree: OrnateShapeObject[] = [
      node("root", "GROUP", [
        node("child-a", "RECT", [node("grand", "CIRCLE")]),
        node("child-b", "TEXT"),
      ]),
    ];

    expect(flattenOrnateExport(tree).map((n) => n.attrs.id)).toEqual([
      "root",
      "child-a",
      "grand",
      "child-b",
    ]);
  });
});
