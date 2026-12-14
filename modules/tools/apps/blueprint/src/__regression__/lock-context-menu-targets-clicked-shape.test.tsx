import { act, fireEvent, render, screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CanvasContextMenu } from "@/Blueprint/Blueprint/CanvasContextMenu";
import { CogniteOrnate } from "@/ornate/ornate";
import { CONTEXT_MENU_REQUEST_EVENT } from "@/ornate/ornate-interactions";
import { Rect } from "@/ornate/shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

/**
 * Regression: "Pressing unlock on a shape that's linked to a page actually locked the page."
 * With the sheet selected, its selection frame covers the shapes on it. A right click on a shape
 * landed on the frame, the menu resolved that to the selection (the sheet) and Lock / Unlock
 * toggled the sheet instead of the shape that was clicked.
 */
describe("right-click Lock / Unlock acts on the clicked item, not the selected sheet", () => {
  let ornate: CogniteOrnate;
  let sheet: Konva.Group;
  let shape: Konva.Shape;

  beforeEach(() => {
    mountOrnateContainer("lock-ctx");
    ornate = new CogniteOrnate({ container: "#lock-ctx" });
    sheet = new Konva.Group({ id: "file-1", type: "FILE_URL", name: "FILE_URL" });
    sheet.add(
      new Konva.Rect({
        width: 400,
        height: 300,
        groupId: "file-1",
        forceSelectGroup: true,
        preventSerialize: true,
      })
    );
    ornate.layers.main.add(sheet);
    ornate.addShape([
      new Rect({
        id: "shape",
        type: "RECT",
        groupId: "file-1",
        parentFileId: "file-1",
        x: 10,
        y: 10,
        width: 50,
        height: 50,
      }),
    ]);
    shape = ornate.getNodeById("shape") as Konva.Shape;
    ornate.setActiveTool("SELECT");
    // The shape is the topmost thing under the pointer; the pointer is over it.
    vi.spyOn(ornate.stage, "getPointerPosition").mockReturnValue({ x: 20, y: 20 });
    vi.spyOn(shape, "intersects").mockReturnValue(true);
    vi.spyOn(sheet.getChildren()[0] as Konva.Shape, "intersects").mockReturnValue(true);
    render(
      <CanvasContextMenu
        ornateViewerRef={{ current: ornate }}
        isReady
        canDelete
        deleteShapes={vi.fn()}
      />
    );
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const rightClickFrame = () => {
    const frame = ornate.transformer.findOne(".back") ?? ornate.transformer;
    act(() => {
      ornate.stage.fire(CONTEXT_MENU_REQUEST_EVENT, { clientX: 40, clientY: 40, target: frame });
    });
  };

  it("locks the shape, then unlocks the shape, and never the sheet", () => {
    ornate.transformer.setSelectedNodes([sheet] as never);
    rightClickFrame();
    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["shape"]);
    fireEvent.click(screen.getByText("Lock"));
    expect(shape.attrs.locked).toBe(true);
    expect(sheet.attrs.locked).toBeFalsy();

    ornate.transformer.setSelectedNodes([sheet] as never);
    rightClickFrame();
    fireEvent.click(screen.getByText("Unlock"));
    expect(shape.attrs.locked).toBe(false);
    expect(sheet.attrs.locked).toBeFalsy();
  });

  it("keeps a multi-selection when the click lands on one of its shapes", () => {
    ornate.addShape([new Rect({ id: "b", type: "RECT", x: 300, y: 200, width: 20, height: 20 })]);
    const b = ornate.getNodeById("b") as Konva.Node;
    ornate.transformer.setSelectedNodes([shape, b] as never);
    rightClickFrame();
    expect(
      ornate.transformer
        .nodes()
        .map((n) => n.id())
        .sort()
    ).toEqual(["b", "shape"]);
  });

  it("keeps a multi-selection when the click lands on an item outside it", () => {
    ornate.addShape([
      new Rect({ id: "b", type: "RECT", x: 300, y: 200, width: 20, height: 20 }),
      new Rect({ id: "c", type: "RECT", x: 340, y: 200, width: 20, height: 20 }),
    ]);
    const b = ornate.getNodeById("b") as Konva.Node;
    const c = ornate.getNodeById("c") as Konva.Node;
    ornate.transformer.setSelectedNodes([b, c] as never);
    rightClickFrame();
    expect(
      ornate.transformer
        .nodes()
        .map((n) => n.id())
        .sort()
    ).toEqual(["b", "c"]);
  });
});
