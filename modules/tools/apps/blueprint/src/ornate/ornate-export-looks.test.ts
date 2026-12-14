import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { CogniteOrnate } from "./ornate";
import { Rect } from "./shapes";
import { applyLook, removeLook } from "./utils/shape-look";

const look = {
  name: "outline",
  attrs: {
    stroke: "#d46ce3",
    strokeWidth: 3,
    strokeScaleEnabled: false,
    fill: "transparent",
    cornerRadius: 4,
    opacity: 1,
  },
};

describe("CogniteOrnate export of shapes wearing a look", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("ornate-export-looks");
    ornate = new CogniteOrnate({ container: "#ornate-export-looks" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const userRect = (id: string) =>
    new Rect({
      id,
      type: "RECT",
      name: "drawing",
      userGenerated: true,
      x: 5,
      y: 6,
      width: 40,
      height: 20,
      fill: "rgba(247, 196, 49, 0.5)",
      stroke: "black",
      strokeWidth: 8,
    });

  it("saves exactly what the shape saved before the look, also while a rule paints it", () => {
    const rect = userRect("r1");
    ornate.addShape([rect]);
    const before = JSON.stringify(ornate.export());

    applyLook(rect.shape, look);
    rect.shape.attrs._originalAttrs = {
      fill: rect.shape.getAttr("fill"),
      stroke: rect.shape.getAttr("stroke"),
      strokeWidth: rect.shape.getAttr("strokeWidth"),
      opacity: 1,
    };
    rect.shape.setAttr("fill", "rgba(255, 0, 0, 0.25)");
    rect.shape.setAttr("_diagramAnnotationHoverBound", true);

    expect(JSON.stringify(ornate.export())).toBe(before);
  });

  it("takes looks off nested drawings and leaves runtime children of groups out", () => {
    const group = new Konva.Group({ id: "drawings-doc-1", type: "GROUP", wrapsFileId: "doc-1" });
    ornate.layers.main.add(group);
    const rect = userRect("nested");
    group.add(rect.shape);
    const before = JSON.stringify(ornate.export());

    applyLook(rect.shape, look);
    group.add(new Konva.Group({ id: "rbadge_nested", preventSerialize: true }));

    const exported = ornate.export();
    expect(JSON.stringify(exported)).toBe(before);
    expect(exported[0].children?.map((c) => c.attrs.id)).toEqual(["nested"]);
  });

  it("history snapshots never see the look, so taking it off is not an undo step", () => {
    const rect = userRect("r2");
    ornate.addShape([rect]);
    ornate.history.rebase();

    applyLook(rect.shape, look);
    expect(ornate.history.commit("Change style")).toBe(false);
    removeLook(rect.shape);
    expect(ornate.history.commit("Change style")).toBe(false);
    expect(ornate.history.getState().canUndo).toBe(false);
  });

  it("keeps exporting shapes without a look the way it always has", () => {
    const rect = userRect("plain");
    ornate.addShape([rect]);
    rect.shape.attrs._originalAttrs = { fill: "gray", stroke: "black", strokeWidth: 8 };
    rect.shape.setAttr("fill", "red");
    rect.shape.setAttr("_diagramAnnotationHoverBound", true);

    const [saved] = ornate.export();
    expect(saved.attrs).toMatchObject({
      fill: "gray",
      stroke: "black",
      strokeWidth: 8,
      _diagramAnnotationHoverBound: true,
    });
    expect(saved.attrs).not.toHaveProperty("_originalAttrs");
  });
});
