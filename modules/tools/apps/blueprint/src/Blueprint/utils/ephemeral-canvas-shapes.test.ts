import type { OrnateShapeObject } from "@/ornate/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes/types";
import { describe, expect, it } from "vitest";
import {
  isEphemeralOrnateExportShape,
  stripEphemeralOrnateExportNodes,
} from "./ephemeral-canvas-shapes";

function node(
  id: string,
  extraAttrs: Partial<OrnateShapeConfig> = {},
  children: OrnateShapeObject[] = []
): OrnateShapeObject {
  return { attrs: { id, ...extraAttrs } as OrnateShapeConfig, className: "Group", children };
}

describe("ephemeral-canvas-shapes", () => {
  it("detects and strips rbadge, ts-rule-tint, and preventSerialize export nodes", () => {
    expect(isEphemeralOrnateExportShape(node("persist-me", { preventSerialize: true }))).toBe(true);
    expect(isEphemeralOrnateExportShape(node("ts-rule-tint-shape-1"))).toBe(true);
    const tree = stripEphemeralOrnateExportNodes([
      node("file-1", { type: "FILE_URL" }, [
        node("ann-1", { type: "RECT" }),
        node("rbadge_ann-1", { name: "relation-badge-group" }),
      ]),
    ]);
    expect(tree[0].children?.map((c) => c.attrs?.id)).toEqual(["ann-1"]);
    expect(stripEphemeralOrnateExportNodes(undefined)).toEqual([]);
  });
});
