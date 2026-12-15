import { AssetCard } from "@/Blueprint/AssetCard/AssetCard";
import { CardHeaderBottomRow } from "@/Blueprint/AssetCard/elements";
import { PinnedShapeCardHeaderActions } from "@/Blueprint/Blueprint/PinnedShapeCardHeaderActions";
import { MORE_ACTION_ORDER, MoreActionsMenu } from "@/Blueprint/Blueprint/shape-actions";
import { useDeleteCanvasShapes } from "@/Blueprint/hooks/useDeleteCanvasShapes";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { CogniteOrnate } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import { act, fireEvent, screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Direct hook imports, stubbed so the card renders without the provider tree.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => ({
    data: [{ identifier: "description", category: "property" }],
  }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useAssetCardQuery", () => ({
  useAssetDetailsQuery: () => ({ data: undefined, isLoading: false }),
  useAssetTimeSeriesQuery: () => ({ data: [], isLoading: false }),
  useAssetSparklineQuery: () => ({ data: [], isLoading: false, error: null }),
}));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(() => "t"), hideToast: vi.fn() }),
}));

/**
 * Regression: the card header showed seven actions in a mixed order with three icon sizes, and
 * the row (with a wide "Attach to sheet" text button) ran past the 320px card. The header now shows
 * five fixed icon slots (Link, Comments, Lock, Customize, More actions); the rest lives in one menu
 * with a fixed order that the floating selection menu shares.
 */
describe("the card header menu fits the card and keeps one fixed order", () => {
  let ornate: CogniteOrnate;
  let node: Konva.Rect;
  let other: Konva.Rect;

  beforeEach(() => {
    mountOrnateContainer("card-menu");
    ornate = new CogniteOrnate({ container: "#card-menu" });
    node = new Konva.Rect({ id: "asset-shape", type: "RECT", coreAssetExternalId: "asset-1" });
    other = new Konva.Rect({ id: "other-shape", type: "RECT" });
    ornate.layers.main.add(
      new Konva.Group({ id: "sheet-1", type: "FILE_URL", fileName: "Plan A" }),
      node,
      other
    );
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const Header = ({ canEdit = true, onChooseFields = vi.fn() }) => {
    const remove = useDeleteCanvasShapes({ current: ornate });
    return (
      <div className="w-[320px]" data-testid="card-320">
        <CardHeaderBottomRow data-testid="row">
          <PinnedShapeCardHeaderActions
            shapeId="asset-shape"
            ornateViewerRef={{ current: ornate }}
            canDelete={canEdit}
            canEdit={canEdit}
            onOpenCommentPanel={vi.fn()}
            resolveCommentCount={() => 3}
            deleteShapes={remove}
            onChooseFields={onChooseFields}
          />
        </CardHeaderBottomRow>
      </div>
    );
  };

  const Floating = ({ nodes }: { nodes: Konva.Node[] }) => {
    const remove = useDeleteCanvasShapes({ current: ornate });
    return (
      <MoreActionsMenu
        nodes={nodes}
        instance={ornate}
        canEdit
        showEditActions
        canDelete
        onDelete={remove}
      />
    );
  };

  /** Top-level rows of the open More actions menu, as labels ("---" is a separator). */
  const menuRows = (container: HTMLElement) => {
    // The Link popover is also a Dropdown in the header: take the one around More actions.
    const dropdown = (screen
      .getByLabelText("More actions")
      .closest("[data-cogs-stub='Dropdown']") ??
      container.querySelector("[data-cogs-stub='Dropdown']")) as HTMLElement;
    const menu = dropdown.lastElementChild as HTMLElement;
    return [...menu.children].map((child) => {
      if (child.tagName === "HR") return "---";
      if (child.getAttribute("data-cogs-stub") === "Menu.Submenu") {
        return child.firstElementChild?.textContent ?? "";
      }
      return child.getAttribute("aria-label") ?? "";
    });
  };

  it("shows exactly five same-style icon buttons: Link, Comments, Lock, Customize, More", () => {
    renderWithProviders(<Header />);
    const row = screen.getByTestId("row");
    const buttons = [...row.querySelectorAll("button")];
    expect(buttons.map((b) => b.getAttribute("aria-label"))).toEqual([
      "Link",
      "Comments",
      "Lock",
      "Customize",
      "More actions",
    ]);
    for (const b of buttons) {
      expect(b.getAttribute("type")).toBe("ghost");
      expect(b.getAttribute("data-cogs-stub")).toBe("Button");
      expect(b.className).toBe(buttons[0].className);
    }
    expect(buttons.some((b) => b.textContent?.trim())).toBe(false);
  });

  it("never lets the row wrap or overflow the card", () => {
    renderWithProviders(<Header />);
    const style = window.getComputedStyle(screen.getByTestId("row"));
    expect(style.flexWrap).toBe("nowrap");
    expect(style.overflow).toBe("hidden");
    expect(style.minWidth).toMatch(/^0(px)?$/);
    // Every button is a fixed-size flex item.
    for (const b of screen.getByTestId("row").querySelectorAll("button")) {
      expect(b.className).toContain("flex-none");
    }
  });

  it("lists sheet, arrange, then a separator and Delete as danger", () => {
    const { container } = renderWithProviders(<Header />);
    expect(menuRows(container)).toEqual(["Attach to sheet", "Arrange", "---", "Delete"]);
    expect(screen.getByLabelText("Delete")).toHaveAttribute("data-destructive", "true");
    expect(MORE_ACTION_ORDER).toEqual(["sheet", "arrange", "update", "delete"]);
  });

  it("gives the floating selection menu the same rows", () => {
    const { container } = renderWithProviders(<Floating nodes={[node]} />);
    expect(menuRows(container)).toEqual(["Attach to sheet", "Arrange", "---", "Delete"]);
  });

  it("drops the sheet row for a multi-selection but keeps arrange and delete", () => {
    const { container } = renderWithProviders(<Floating nodes={[node, other]} />);
    expect(menuRows(container)).toEqual(["Arrange", "---", "Delete"]);
  });

  it("keeps viewers to the sheet row (disabled), with Lock disabled in its slot", () => {
    ornate.readOnly = true;
    const { container } = renderWithProviders(<Header canEdit={false} />);
    expect(menuRows(container)).toEqual(["Attach to sheet"]);
    expect(screen.getByLabelText("Lock")).toBeDisabled();
    expect(container.querySelector("[data-cogs-stub='Menu.Submenu']")).toHaveAttribute(
      "aria-disabled",
      "true"
    );
  });

  describe("every action still works from the menu", () => {
    it("attaches to a sheet, then locks and unlocks, one undo step each", () => {
      renderWithProviders(<Header />);
      fireEvent.click(screen.getByLabelText("Plan A"));
      expect(node.attrs.groupId).toBe("sheet-1");

      fireEvent.click(screen.getByLabelText("Lock"));
      expect(node.attrs.locked).toBe(true);
      expect(screen.getByLabelText("Unlock")).toBeInTheDocument();
      fireEvent.click(screen.getByLabelText("Unlock"));
      expect(node.attrs.locked).toBeFalsy();
    });

    it("arranges", () => {
      renderWithProviders(<Header />);
      expect(node.zIndex()).toBeLessThan(other.zIndex());
      fireEvent.click(screen.getByLabelText("Bring to front"));
      expect(node.zIndex()).toBeGreaterThan(other.zIndex());
    });

    it("deletes in one undoable step", () => {
      renderWithProviders(<Header />);
      fireEvent.click(screen.getByLabelText("Delete"));
      expect(ornate.getNodeById("asset-shape", { silent: true })).toBeUndefined();
      act(() => ornate.history.undo());
      expect(ornate.getNodeById("asset-shape", { silent: true })).toBeDefined();
    });

    it("opens the Customize panel from the gear, the only gear in the header", () => {
      renderWithProviders(
        <AssetCard
          assetExternalId="asset-1"
          assetName="Pump 101"
          position={{ x: 0, y: 0 }}
          onClose={vi.fn()}
          headerActions={({ onChooseFields }) => (
            <PinnedShapeCardHeaderActions
              shapeId="asset-shape"
              ornateViewerRef={{ current: ornate }}
              canDelete
              resolveCommentCount={() => 0}
              deleteShapes={vi.fn()}
              onChooseFields={onChooseFields}
            />
          )}
        />,
        { mockClient: createMockCogniteClient() }
      );
      expect(screen.getAllByLabelText("Customize")).toHaveLength(1);
      expect(screen.queryByText("Card fields")).not.toBeInTheDocument();
      fireEvent.click(screen.getByLabelText("Customize"));
      expect(screen.getByText("Card fields")).toBeInTheDocument();
      expect(screen.queryByLabelText("Choose fields")).not.toBeInTheDocument();
    });
  });
});
