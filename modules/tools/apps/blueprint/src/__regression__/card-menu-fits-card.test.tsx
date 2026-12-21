import { CardHeaderBottomRow } from "@/Blueprint/AssetCard/elements";
import { PinnedShapeCardHeaderActions } from "@/Blueprint/Blueprint/PinnedShapeCardHeaderActions";
import { useDeleteCanvasShapes } from "@/Blueprint/hooks/useDeleteCanvasShapes";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { CogniteOrnate } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import { screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => ({
    data: [{ identifier: "description", category: "property" }],
  }),
}));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(() => "t"), hideToast: vi.fn() }),
}));

describe("the card header menu fits the card and keeps one fixed order", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("card-menu");
    ornate = new CogniteOrnate({ container: "#card-menu" });
    ornate.layers.main.add(
      new Konva.Group({ id: "sheet-1", type: "FILE_URL", fileName: "Plan A" }),
      new Konva.Rect({ id: "asset-shape", type: "RECT", coreAssetExternalId: "asset-1" })
    );
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const Header = ({ canEdit = true }) => {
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
            onChooseFields={vi.fn()}
          />
        </CardHeaderBottomRow>
      </div>
    );
  };

  const menuRows = (container: HTMLElement) => {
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
});
