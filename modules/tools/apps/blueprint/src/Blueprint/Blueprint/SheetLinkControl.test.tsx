import { CogniteOrnate } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { fireEvent, render, screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { SheetLinkMenuItem } from "./SheetLinkControl";

describe("SheetLinkMenuItem", () => {
  let ornate: CogniteOrnate;
  let node: Konva.Rect;
  let sheetA: Konva.Group;
  let sheetB: Konva.Group;

  beforeEach(() => {
    mountOrnateContainer("sheet-link-control");
    ornate = new CogniteOrnate({ container: "#sheet-link-control" });
    sheetA = new Konva.Group({ id: "sheet-a", type: "FILE_URL", fileName: "Plan A" });
    sheetB = new Konva.Group({ id: "sheet-b", type: "FILE_URL", fileName: "Plan B" });
    node = new Konva.Rect({ id: "item", type: "RECT" });
    ornate.layers.main.add(sheetA, sheetB, node);
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const renderControl = (props: { canEdit?: boolean; nodes?: Konva.Node[] } = {}) =>
    render(
      <SheetLinkMenuItem
        instance={ornate}
        nodes={props.nodes ?? [node]}
        canEdit={props.canEdit ?? true}
      />
    );

  const row = () => screen.getByTestId("sheet-link-control");
  const submenu = (container: HTMLElement) =>
    container.querySelector("[data-cogs-stub='Menu.Submenu']");

  it("says 'Attach to sheet' with a dot while the shape is not attached", () => {
    renderControl();
    expect(row()).toHaveTextContent("Attach to sheet");
    expect(row()).not.toHaveAttribute("title");
    expect(screen.getByTestId("sheet-link-unattached-dot")).toBeInTheDocument();
  });

  it("shows just the sheet's name, without the dot, when attached", () => {
    node.setAttr("groupId", "sheet-a");
    renderControl();
    expect(row()).toHaveTextContent(/^Plan A$/);
    expect(row()).toHaveAttribute("aria-label", "Attached to Plan A");
    expect(screen.queryByTestId("sheet-link-unattached-dot")).toBeNull();
  });

  it("lists Not attached first, then the sheets", () => {
    renderControl();
    const items = screen.getAllByLabelText(/^(Not attached|Plan [AB])$/).map((e) => e.textContent);
    expect(items).toEqual(["Not attached", "Plan A", "Plan B"]);
  });

  it("attaches and detaches, one undo step each", () => {
    renderControl();
    fireEvent.click(screen.getByLabelText("Plan B"));
    expect(node.attrs.groupId).toBe("sheet-b");
    ornate.history.undo();
    expect(node.attrs.groupId).toBeUndefined();

    fireEvent.click(screen.getByLabelText("Plan A"));
    expect(node.attrs.groupId).toBe("sheet-a");
    fireEvent.click(screen.getByLabelText("Not attached"));
    expect(node.attrs.groupId).toBeUndefined();
    ornate.history.undo();
    expect(node.attrs.groupId).toBe("sheet-a");
    ornate.history.undo();
    expect(node.attrs.groupId).toBeUndefined();
  });

  it("is disabled with the reason for a locked shape", () => {
    node.setAttr("locked", true);
    const { container } = renderControl();
    expect(submenu(container)).toHaveAttribute("aria-disabled", "true");
    expect(submenu(container)?.getAttribute("data-disabled-reason")).toBeTruthy();
    expect(row()).not.toHaveAttribute("title");
  });

  it("is disabled for shapes that follow their parent, e.g. annotation boxes", () => {
    node.setAttr("parentAssetShapeId", "asset");
    const { container } = renderControl();
    expect(submenu(container)).toHaveAttribute("aria-disabled", "true");
  });

  it("is disabled when the user can't edit", () => {
    const { container } = renderControl({ canEdit: false });
    expect(submenu(container)).toHaveAttribute("aria-disabled", "true");
    expect(submenu(container)).toHaveAttribute("data-disabled-reason", "View only");
    expect(row()).not.toHaveAttribute("title");
  });

  it("is hidden for a multi-selection and for sheets", () => {
    const other = new Konva.Rect({ id: "other", type: "RECT" });
    ornate.layers.main.add(other);
    const { container, rerender } = renderControl({ nodes: [node, other] });
    expect(container.firstChild).toBeNull();
    rerender(<SheetLinkMenuItem instance={ornate} nodes={[sheetA]} canEdit />);
    expect(container.firstChild).toBeNull();
  });
});
