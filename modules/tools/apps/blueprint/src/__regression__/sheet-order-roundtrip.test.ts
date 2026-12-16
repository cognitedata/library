import { executeArrange } from "@/ornate/actions/execute";
import { sortSiblingsByZOrderAttr } from "@/ornate/arrange/z-order";
import { changeAttachment } from "@/ornate/attachment";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

describe("sheet stacking order survives a save and load", () => {
  let ornate: CogniteOrnate;
  beforeEach(() => {
    mountOrnateContainer("sheet-order");
    ornate = new CogniteOrnate({ container: "#sheet-order" });
    for (const id of ["a", "b", "c"]) {
      ornate.layers.main.add(new Konva.Group({ id, type: "FILE_URL", x: 0, y: 0 }));
    }
    ornate.addShape([
      new Rect({
        id: "drawing",
        groupId: "a",
        x: 5,
        y: 5,
        width: 30,
        height: 20,
        userGenerated: true,
      }),
      new Rect({
        id: "chip",
        x: 10,
        y: 10,
        width: 80,
        height: 24,
        userGenerated: true,
        name: "drawing",
        coreTimeseriesExternalId: "T",
      }),
    ]);
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const sheetsOnScreen = () =>
    ornate.layers.main
      .getChildren()
      .filter((n) => n.attrs.type === "FILE_URL")
      .map((n) => n.id());
  /** The order the next load restores: the export, sorted by `zOrder` the way the DMS reader does. */
  const sheetsAfterReload = () =>
    sortSiblingsByZOrderAttr(ornate.export())
      .filter((s) => (s as { attrs: { type?: string } }).attrs.type === "FILE_URL")
      .map((s) => (s as { attrs: { id: string } }).attrs.id);

  it("keeps the order of untouched sheets after attachments", () => {
    const before = sheetsOnScreen();
    expect(changeAttachment(ornate, ornate.getNodeById("drawing") as Konva.Node, "b")).toBe(true);
    expect(changeAttachment(ornate, ornate.getNodeById("chip") as Konva.Node, "a")).toBe(true);
    expect(sheetsOnScreen()).toEqual(before);
    expect(sheetsAfterReload()).toEqual(before);
  });

  it("keeps the order of sheets in an arranged blueprint after attachments", () => {
    executeArrange(ornate, [ornate.getNodeById("a") as Konva.Node], "front");
    const before = sheetsOnScreen();
    expect(before).toEqual(["b", "c", "a"]);
    expect(changeAttachment(ornate, ornate.getNodeById("drawing") as Konva.Node, "c")).toBe(true);
    expect(changeAttachment(ornate, ornate.getNodeById("chip") as Konva.Node, "b")).toBe(true);
    expect(sheetsOnScreen()).toEqual(before);
    expect(sheetsAfterReload()).toEqual(before);
    ornate.history.undo();
    ornate.history.undo();
    expect(sheetsOnScreen()).toEqual(before);
    expect(sheetsAfterReload()).toEqual(before);
  });
});
