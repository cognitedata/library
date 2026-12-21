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

  it("strips looks and runtime attrs on export, including inside drawing wrapper groups", () => {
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

  it("history snapshots never see the look", () => {
    const rect = userRect("r2");
    ornate.addShape([rect]);
    ornate.history.rebase();
    applyLook(rect.shape, look);
    expect(ornate.history.commit("Change style")).toBe(false);
    removeLook(rect.shape);
    expect(ornate.history.getState().canUndo).toBe(false);
  });
});
