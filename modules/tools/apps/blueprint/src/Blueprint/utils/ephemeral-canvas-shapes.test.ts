import type { OrnateShapeObject } from "@/ornate/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes/types";
import { describe, expect, it } from "vitest";

import {
  isEphemeralCanvasShapeInstance,
  isEphemeralOrnateExportShape,
  stripEphemeralCanvasShapeInstances,
  stripEphemeralOrnateExportNodes,
} from "./ephemeral-canvas-shapes";

function node(
  id: string,
  extraAttrs: Partial<OrnateShapeConfig> = {},
  children: OrnateShapeObject[] = []
): OrnateShapeObject {
  return {
    attrs: { id, ...extraAttrs } as OrnateShapeConfig,
    className: "Group",
    children,
  };
}

describe("ephemeral-canvas-shapes", () => {
  it("detects relation badge ornate export nodes", () => {
    expect(
      isEphemeralOrnateExportShape(node("rbadge_shape-1", { name: "relation-badge-group" }))
    ).toBe(true);
  });

  it("strips rbadge nodes from ornate export trees", () => {
    const tree = stripEphemeralOrnateExportNodes([
      node("file-1", { type: "FILE_URL" }, [
        node("ann-1", { type: "RECT" }),
        node("rbadge_ann-1", { name: "relation-badge-group" }),
      ]),
    ]);
    expect(tree).toHaveLength(1);
    expect(tree[0].children?.map((c) => c.attrs?.id)).toEqual(["ann-1"]);
  });

  it("detects ts-rule-tint ornate export nodes by id prefix", () => {
    expect(isEphemeralOrnateExportShape(node("ts-rule-tint-shape-1"))).toBe(true);
  });

  it("detects preventSerialize ornate export nodes", () => {
    expect(isEphemeralOrnateExportShape(node("persist-me", { preventSerialize: true }))).toBe(true);
  });

  it("detects ts-rule-tint canvas shape instances", () => {
    expect(
      isEphemeralCanvasShapeInstance({
        externalId: "bp_shape_tint",
        shapeConfig: { attrs: { id: "ts-rule-tint-ann-1", name: "ts-rule-tint" } },
      } as never)
    ).toBe(true);
  });

  it("returns input unchanged when no ephemeral canvas rows exist", () => {
    const shapes = [
      { externalId: "bp_shape_ann-1", className: "Rect", parentShapeId: "bp_shape_file-1" },
    ] as never[];
    expect(stripEphemeralCanvasShapeInstances(shapes)).toBe(shapes);
  });

  it("stripEphemeralOrnateExportNodes handles undefined input", () => {
    expect(stripEphemeralOrnateExportNodes(undefined)).toEqual([]);
  });

  it("drops persisted CanvasShape badge rows and their children", () => {
    const badgeParent = "bp_shape_rbadge_ann-1";
    const filtered = stripEphemeralCanvasShapeInstances([
      {
        externalId: badgeParent,
        attrsName: "relation-badge-group",
        shapeConfig: { id: "rbadge_ann-1", attrs: { id: "rbadge_ann-1" } },
      } as never,
      {
        externalId: "bp_shape_badge-child",
        parentShapeId: badgeParent,
        className: "Rect",
      } as never,
      {
        externalId: "bp_shape_ann-1",
        parentShapeId: "bp_shape_file-1",
        className: "Rect",
      } as never,
    ]);
    expect(filtered.map((s) => s.externalId)).toEqual(["bp_shape_ann-1"]);
    expect(isEphemeralCanvasShapeInstance(filtered[0])).toBe(false);
  });

  it("detects preventSerialize ornate export shapes", () => {
    expect(
      isEphemeralOrnateExportShape({
        attrs: { id: "overlay-1", preventSerialize: true },
      } as never)
    ).toBe(true);
  });

  it("detects ts-rule-tint overlay shapes by name", () => {
    expect(
      isEphemeralOrnateExportShape({
        attrs: { id: "tint-1", name: "ts-rule-tint" },
      } as never)
    ).toBe(true);
    expect(
      isEphemeralCanvasShapeInstance({
        externalId: "bp_shape_tint",
        shapeConfig: { attrs: { id: "tint-1", name: "ts-rule-tint" } },
      } as never)
    ).toBe(true);
  });

  it("returns the same array when no ephemeral canvas shapes exist", () => {
    const shapes = [{ externalId: "bp_shape_ann-1", className: "Rect" } as never];
    expect(stripEphemeralCanvasShapeInstances(shapes)).toBe(shapes);
  });
});
