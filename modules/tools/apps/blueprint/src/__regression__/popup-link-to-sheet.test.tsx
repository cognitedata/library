import { PinnedShapeCardHeaderActions } from "@/Blueprint/Blueprint/PinnedShapeCardHeaderActions";
import { CogniteOrnate } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import { fireEvent, screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

/**
 * Regression: "link to a sheet from the popup menu, especially when not linked". The only way to
 * attach a shape to a sheet was the Inspector's "Attached to"; a freshly linked asset's card had
 * no such control.
 */
describe("the pinned card header More actions menu offers Attach to sheet", () => {
  let ornate: CogniteOrnate;
  let node: Konva.Rect;

  beforeEach(() => {
    mountOrnateContainer("popup-sheet-link");
    ornate = new CogniteOrnate({ container: "#popup-sheet-link" });
    node = new Konva.Rect({ id: "asset-shape", type: "RECT", coreAssetExternalId: "asset-1" });
    ornate.layers.main.add(
      new Konva.Group({ id: "sheet-1", type: "FILE_URL", fileName: "Plan A" }),
      node
    );
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const renderHeader = (canEdit = true) =>
    renderWithProviders(
      <PinnedShapeCardHeaderActions
        shapeId="asset-shape"
        ornateViewerRef={{ current: ornate }}
        canDelete={canEdit}
        canEdit={canEdit}
        resolveCommentCount={() => 0}
        deleteShapes={vi.fn()}
      />
    );

  it("marks an unattached shape and attaches in one undo step", () => {
    renderHeader();
    expect(screen.getByTestId("sheet-link-control")).toHaveTextContent("Attach to sheet");
    expect(screen.getByTestId("sheet-link-unattached-dot")).toBeInTheDocument();
    fireEvent.click(screen.getByLabelText("Plan A"));
    expect(node.attrs.groupId).toBe("sheet-1");
    ornate.history.undo();
    expect(node.attrs.groupId).toBeUndefined();
  });

  it("is disabled for viewers", () => {
    const { container } = renderHeader(false);
    expect(container.querySelector("[data-cogs-stub='Menu.Submenu']")).toHaveAttribute(
      "aria-disabled",
      "true"
    );
  });
});
