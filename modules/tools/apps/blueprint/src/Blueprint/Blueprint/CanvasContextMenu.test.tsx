import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { act, fireEvent, render, screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { provideSheetUpdateCheck } from "@/Blueprint/updates/sheet-update-check";
import { clearClipboard } from "@/ornate/actions/clipboard";
import { executeCopy } from "@/ornate/actions/execute";
import { CogniteOrnate } from "@/ornate/ornate";
import { CONTEXT_MENU_REQUEST_EVENT } from "@/ornate/ornate-interactions";
import { Rect } from "@/ornate/shapes";

import { CanvasContextMenu } from "./CanvasContextMenu";

describe("CanvasContextMenu", () => {
  let ornate: CogniteOrnate;
  const deleteShapes = vi.fn();

  const renderMenu = (props: { canDelete?: boolean } = {}) =>
    render(
      <CanvasContextMenu
        ornateViewerRef={{ current: ornate }}
        isReady
        canDelete={props.canDelete ?? true}
        deleteShapes={deleteShapes}
      />
    );

  const openAt = (target: unknown) =>
    act(() => {
      ornate.stage.fire(CONTEXT_MENU_REQUEST_EVENT, { clientX: 40, clientY: 40, target });
    });

  beforeEach(() => {
    vi.clearAllMocks();
    clearClipboard();
    mountOrnateContainer("ctx-host");
    ornate = new CogniteOrnate({ container: "#ctx-host" });
    ornate.addShape([new Rect({ id: "a", x: 0, y: 0, width: 50, height: 50 })]);
    ornate.history.rebase();
    ornate.setActiveTool?.("SELECT");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("renders nothing until requested", () => {
    renderMenu();
    expect(screen.queryByText("Paste")).toBeNull();
  });

  it("on a shape: selects it and offers the full action set, Delete last", () => {
    renderMenu();
    openAt(ornate.getNodeById("a"));
    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a"]);
    const order = ["Cut", "Copy", "Paste", "Arrange", "Delete"].map((t) => screen.getByText(t));
    for (let i = 1; i < order.length; i++) {
      expect(
        order[i - 1].compareDocumentPosition(order[i]) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
  });

  it("on the selection frame of a selected shape: acts on the selection", () => {
    renderMenu();
    const shape = ornate.getNodeById("a")!;
    ornate.transformer.setSelectedNodes([shape] as never);
    const frameBack = ornate.transformer.findOne(".back") ?? ornate.transformer;
    openAt(frameBack);
    expect(screen.getByText("Delete")).toBeTruthy();
    expect(screen.getByText("Arrange")).toBeTruthy();
  });

  const disabledRow = (reason: string) => {
    const row = document.querySelector(`[data-disabled-reason="${reason}"]`);
    expect(row).toHaveAttribute("aria-disabled", "true");
    return row;
  };

  it("explains unavailable locks and toggles an attached item independently", () => {
    const sheet = new Konva.Group({ id: "sheet", type: "FILE_URL" });
    const item = ornate.getNodeById("a")!;
    ornate.layers.main.add(sheet);
    renderMenu();
    openAt(item);
    expect(disabledRow("Attach to a sheet to lock")).toHaveTextContent("Lock");
    item.setAttr("parentFileId", sheet.id());
    openAt(item);
    fireEvent.click(screen.getByText("Lock"));
    expect(item.attrs.locked).toBe(true);
    openAt(item);
    fireEvent.click(screen.getByText("Unlock"));
    expect(item.attrs.locked).toBe(false);
    sheet.setAttr("locked", true);
    openAt(item);
    expect(disabledRow("Sheet is locked")).toHaveTextContent("Unlock");
  });

  it("on empty canvas: Paste only", () => {
    renderMenu();
    openAt(null);
    expect(screen.getByText("Paste")).toBeTruthy();
    for (const t of ["Cut", "Copy", "Arrange", "Delete"]) expect(screen.queryByText(t)).toBeNull();
  });

  it.each([
    ["panned", () => ornate.stage.x(ornate.stage.x() + 40)],
    ["zoomed", () => ornate.stage.scale({ x: 2, y: 2 })],
  ])("closes when the canvas is %s by any means", (_name, move) => {
    renderMenu();
    openAt(null);
    expect(screen.getByText("Paste")).toBeTruthy();

    act(() => {
      move();
    });

    expect(screen.queryByText("Paste")).toBeNull();
  });

  it("Delete goes through the shared delete path", () => {
    renderMenu();
    openAt(ornate.getNodeById("a"));
    fireEvent.click(screen.getByText("Delete"));
    expect(deleteShapes).toHaveBeenCalledTimes(1);
    expect(screen.queryByText("Paste")).toBeNull();
  });

  it("Paste on empty canvas pastes the clipboard", () => {
    executeCopy(ornate, [ornate.getNodeById("a")!]);
    renderMenu();
    openAt(null);
    fireEvent.click(screen.getByText("Paste"));
    expect(ornate.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize)).toHaveLength(
      2
    );
  });

  it("Paste lands at the pointer where the menu was opened", () => {
    ornate.getNodeById("a")!.setAttrs({ x: 100, y: 100 });
    executeCopy(ornate, [ornate.getNodeById("a")!]);
    vi.spyOn(ornate.host, "matches").mockReturnValue(true);
    vi.spyOn(ornate.stage, "getRelativePointerPosition").mockReturnValue({ x: 300, y: 400 });
    renderMenu();
    openAt(null);
    fireEvent.click(screen.getByText("Paste"));
    const [pasted] = ornate.transformer.nodes();
    expect([pasted.x(), pasted.y()]).toEqual([300, 400]);
  });

  it("closes on Escape and on an outside click", () => {
    renderMenu();
    openAt(null);
    fireEvent.keyDown(window, { key: "Escape" });
    expect(screen.queryByText("Paste")).toBeNull();

    openAt(null);
    expect(screen.getByText("Paste")).toBeTruthy();
    fireEvent.mouseDown(document.body);
    expect(screen.queryByText("Paste")).toBeNull();
  });

  it("is not offered when a viewer right-clicks empty canvas", () => {
    ornate.readOnly = true;
    renderMenu();
    openAt(null);
    expect(screen.queryByText("Paste")).toBeNull();
  });

  describe("Check this sheet for updates", () => {
    const CHECK = "Check this sheet for updates";
    const addSheet = () => {
      const sheet = new Konva.Group({ id: "sheet-1", type: "FILE_URL", width: 100, height: 80 });
      ornate.layers.main.add(sheet);
      return sheet;
    };

    it("checks the right-clicked sheet when the blueprint page offers it (editors)", () => {
      const check = vi.fn();
      const withdraw = provideSheetUpdateCheck(ornate, check);
      const sheet = addSheet();
      renderMenu();
      openAt(sheet);

      fireEvent.click(screen.getByText(CHECK));

      expect(check).toHaveBeenCalledWith("sheet-1");
      expect(screen.queryByText("Paste")).toBeNull();
      withdraw();
    });

    it("a right click on an unselected sheet's image selects the sheet and shows its menu", () => {
      const withdraw = provideSheetUpdateCheck(ornate, vi.fn());
      const sheet = addSheet();
      // A sheet's image is never saved (preventSerialize) and stands in for its sheet.
      const image = new Konva.Rect({
        width: 100,
        height: 80,
        groupId: "sheet-1",
        forceSelectGroup: true,
        preventSerialize: true,
      });
      sheet.add(image);
      ornate.transformer.setSelectedNodes([]);
      renderMenu();
      openAt(image);

      expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["sheet-1"]);
      expect(screen.getByText(CHECK)).toBeInTheDocument();
      expect(screen.getByText("Delete")).toBeInTheDocument();
      withdraw();
    });

    it("is not offered to viewers, on other shapes, or when the page doesn't offer it", () => {
      const sheet = addSheet();
      renderMenu();
      openAt(sheet);
      expect(screen.queryByText(CHECK)).toBeNull();

      const withdraw = provideSheetUpdateCheck(ornate, vi.fn());
      openAt(ornate.getNodeById("a"));
      expect(screen.queryByText(CHECK)).toBeNull();

      ornate.readOnly = true;
      openAt(sheet);
      expect(screen.queryByText(CHECK)).toBeNull();
      withdraw();
    });
  });
});
