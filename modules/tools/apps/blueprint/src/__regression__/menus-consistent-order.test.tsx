import { CanvasContextMenu } from "@/Blueprint/Blueprint/CanvasContextMenu";
import { cdfResourceAriaLabel } from "@/Blueprint/Blueprint/LinkControl/cdf-fusion-url";
import { PinnedShapeCardHeaderActions } from "@/Blueprint/Blueprint/PinnedShapeCardHeaderActions";
import {
  linkDisabledReason,
  orderSelectionControls,
} from "@/Blueprint/Blueprint/selection-controls";
import {
  CustomizeMenu,
  MoreActionsMenu,
  shapeActionButton,
} from "@/Blueprint/Blueprint/shape-actions";
import { BlueprintActions } from "@/Blueprint/TopBar/BlueprintActions";
import TopBar from "@/Blueprint/TopBar/TopBar";
import { ReportsSidebar } from "@/Blueprint/components/ReportsModal/ReportsSidebar";
import { ShapeLinkPopover } from "@/Blueprint/components/ShapeLinkPanel/ShapeLinkPopover";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { provideSheetUpdateCheck } from "@/Blueprint/updates/sheet-update-check";
import type { BlueprintActionAvailability } from "@/Blueprint/utils/blueprint-actions";
import { ICON_GLYPHS } from "@/cogs-compat/icon-map";
import { CogniteOrnate } from "@/ornate/ornate";
import { CONTEXT_MENU_REQUEST_EVENT } from "@/ornate/ornate-interactions";
import { ContextMenu } from "@/ornate/react/components/context-menu/context-menu";
import { LockControl } from "@/ornate/react/components/context-menu/controls/lock-control";
import type { ControlProps } from "@/ornate/react/components/context-menu/controls/types";
import { selectedShapesAtom } from "@/ornate/state";
import { ReportsPage } from "@/pages/ReportsPage";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import {
  renderWithProviders,
  renderWithoutProviders,
  screen,
} from "@/test-utils/renderWithProviders";
import { IconDots } from "@tabler/icons-react";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import Konva from "konva";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Toasts, navigation and saved reports stubbed so the menus render without the provider tree.
vi.mock("@/components/Toast/ToastProvider", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/components/Toast/ToastProvider")>()),
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return { ...actual, useNavigation: () => ({ navigate: vi.fn(), currentPage: "blueprint" }) };
});
vi.mock("@/Blueprint/reports/useSavedReports", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/reports/useSavedReports")>();
  return {
    ...actual,
    useSavedReports: vi.fn(),
    useDeleteReport: vi.fn(() => ({ mutateAsync: vi.fn(), isPending: false })),
    useDownloadReport: vi.fn(() => ({ mutateAsync: vi.fn(), isPending: false })),
  };
});

import { useSavedReports } from "@/Blueprint/reports/useSavedReports";

/**
 * Regression: the same selection actions were listed in different orders (and with different
 * rows) in the right-click menu, the floating More actions menu and the card More menu; the top
 * bar put Save before the save status; the overflow icon was vertical dots in some places and
 * horizontal in others; the Reports menus had no separator or danger Delete.
 */

/** Top-level rows of a menu element as labels ("---" is a separator). */
const rowsOf = (menu: Element) =>
  [...menu.children].map((child) => {
    if (child.tagName === "HR") return "---";
    if (child.getAttribute("data-cogs-stub") === "Menu.Submenu") {
      return child.firstElementChild?.textContent ?? "";
    }
    return child.getAttribute("aria-label") ?? "";
  });

describe("selection menus list the shared rows in one order", () => {
  let ornate: CogniteOrnate;
  let rect: Konva.Rect;
  let rect2: Konva.Rect;
  let sheet: Konva.Group;
  let text: Konva.Text;
  let withdraw: () => void;

  beforeEach(() => {
    mountOrnateContainer("menus-order");
    ornate = new CogniteOrnate({ container: "#menus-order" });
    sheet = new Konva.Group({ id: "sheet-1", type: "FILE_URL", fileName: "Plan A" });
    rect = new Konva.Rect({ id: "rect-1", type: "RECT", width: 20, height: 20 });
    rect2 = new Konva.Rect({ id: "rect-2", type: "RECT", width: 20, height: 20 });
    text = new Konva.Text({ id: "text-1", type: "TEXT", text: "hi" });
    ornate.layers.main.add(sheet, rect, rect2, text);
    ornate.history.rebase();
    ornate.setActiveTool?.("SELECT");
    withdraw = provideSheetUpdateCheck(ornate, vi.fn());
  });
  afterEach(() => {
    withdraw();
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const rightClickRows = (nodes: Konva.Node[], canDelete: boolean) => {
    const view = renderWithoutProviders(
      <CanvasContextMenu
        ornateViewerRef={{ current: ornate }}
        isReady
        canDelete={canDelete}
        deleteShapes={vi.fn()}
      />
    );
    ornate.transformer.setSelectedNodes(nodes as never);
    act(() => {
      ornate.stage.fire(CONTEXT_MENU_REQUEST_EVENT, { clientX: 5, clientY: 5, target: nodes[0] });
    });
    const menu = view.container.querySelector("[role='presentation'] > [data-cogs-stub='Menu']");
    const rows = rowsOf(menu as Element);
    // Cut, Copy, Paste, separator, then Lock (editors) and the shared rows.
    expect(rows.slice(0, 4)).toEqual(["Cut", "Copy", "Paste", "---"]);
    view.unmount();
    return rows.slice(4);
  };

  const moreRows = (nodes: Konva.Node[], canEdit: boolean) => {
    const view = renderWithoutProviders(
      <MoreActionsMenu
        nodes={nodes}
        instance={ornate}
        canEdit={canEdit}
        showEditActions={canEdit}
        canDelete={canEdit}
        onDelete={vi.fn()}
      />
    );
    const dropdown = view.container.querySelector("[data-cogs-stub='Dropdown']") as HTMLElement;
    const rows = rowsOf(dropdown.lastElementChild as Element);
    view.unmount();
    return rows;
  };

  const cardRows = (canEdit: boolean) => {
    rect.setAttr("coreAssetExternalId", "asset-1");
    const view = renderWithProviders(
      <PinnedShapeCardHeaderActions
        shapeId="rect-1"
        ornateViewerRef={{ current: ornate }}
        canDelete={canEdit}
        canEdit={canEdit}
        resolveCommentCount={() => 0}
        deleteShapes={vi.fn()}
      />
    );
    // The card header's Link popover is a Dropdown too: take the one around More actions.
    const dropdown = view
      .getByLabelText("More actions")
      .closest("[data-cogs-stub='Dropdown']") as HTMLElement;
    const rows = rowsOf(dropdown.lastElementChild as Element);
    view.unmount();
    return rows;
  };

  it("sheet: Arrange, Check this sheet for updates, separator, Delete everywhere", () => {
    const expected = ["Arrange", "Check this sheet for updates", "---", "Delete"];
    expect(rightClickRows([sheet], true)).toEqual(["Lock", ...expected]);
    expect(moreRows([sheet], true)).toEqual(expected);
  });

  it("rectangle: Attach to sheet, Arrange, separator, Delete everywhere", () => {
    const expected = ["Attach to sheet", "Arrange", "---", "Delete"];
    expect(rightClickRows([rect], true)).toEqual(["Lock", ...expected]);
    expect(moreRows([rect], true)).toEqual(expected);
  });

  it("text and image: the rows of a rectangle, everywhere", () => {
    const expected = ["Attach to sheet", "Arrange", "---", "Delete"];
    ornate.layers.main.add(text);
    expect(rightClickRows([text], true)).toEqual(["Lock", ...expected]);
    expect(moreRows([text], true)).toEqual(expected);

    const image = new Konva.Rect({ id: "img-1", type: "IMAGE", width: 10, height: 10 });
    ornate.layers.main.add(image);
    expect(rightClickRows([image], true)).toEqual(["Lock", ...expected]);
    expect(moreRows([image], true)).toEqual(expected);
  });

  it("card: the same rows", () => {
    const rows = cardRows(true);
    expect(rows).toEqual(["Attach to sheet", "Arrange", "---", "Delete"]);
  });

  it("multi-selection: Arrange, separator, Delete everywhere", () => {
    const expected = ["Arrange", "---", "Delete"];
    expect(rightClickRows([rect, rect2], true)).toEqual(["Lock", ...expected]);
    expect(moreRows([rect, rect2], true)).toEqual(expected);
  });

  it("time series tag: no unit row anywhere (the unit lives in Customize)", () => {
    rect.setAttr("coreTimeseriesExternalId", "ts-1");
    const expected = ["Attach to sheet", "Arrange", "---", "Delete"];
    expect(rightClickRows([rect], true)).toEqual(["Lock", ...expected]);
    expect(moreRows([rect], true)).toEqual(expected);
    expect(cardRows(true)).toEqual(expected);
    expect(moreRows([rect, rect2], true)).toEqual(["Arrange", "---", "Delete"]);
  });

  it("viewer: only Attach to sheet (disabled), no Lock, no edit rows, no Delete everywhere", () => {
    ornate.setReadOnly(true);
    rect.setAttr("coreTimeseriesExternalId", "ts-1");
    const expected = ["Attach to sheet"];
    expect(rightClickRows([rect], false)).toEqual(expected);
    expect(moreRows([rect], false)).toEqual(expected);
  });
});

describe("the floating selection menu has one visible order for every selection", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("floating-order");
    ornate = new CogniteOrnate({ container: "#floating-order" });
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const Link: React.FC<ControlProps> = ({ nodes, instance }) => (
    <ShapeLinkPopover
      ornate={instance}
      nodes={nodes}
      canEdit={!instance.readOnly}
      disabledReason={linkDisabledReason(nodes)}
    />
  );
  const CommentsStub: React.FC<ControlProps> = () => <button type="button" aria-label="Comments" />;
  const More: React.FC<ControlProps> = ({ nodes, instance }) => (
    <MoreActionsMenu
      nodes={nodes}
      instance={instance}
      canEdit={!instance.readOnly}
      showEditActions={!instance.readOnly}
      canDelete={!instance.readOnly}
      onDelete={vi.fn()}
    />
  );

  const SLOTS = ["Link", "Comments", "Lock", "Unlock", "Customize", "More actions"];

  /**
   * Visible controls left to right (the rows of the More menu are not controls); a disabled slot
   * is listed as "<label> (off)".
   */
  const visibleOrder = (nodes: Konva.Node[]) => {
    ornate.layers.main.add(...(nodes as Konva.Shape[]));
    ornate.transformer.setSelectedNodes(nodes as never);
    const view = renderWithoutProviders(
      <RecoilRoot initializeState={({ set }) => set(selectedShapesAtom, nodes)}>
        <ContextMenu
          instance={ornate}
          additionalControls={() =>
            orderSelectionControls({
              link: Link,
              comments: CommentsStub,
              lock: LockControl,
              customize: CustomizeMenu,
              more: More,
            })
          }
        />
      </RecoilRoot>
    );
    const menu = view.container.querySelector(".ornate-context-menu") as HTMLElement;
    const order: string[] = [];
    for (const el of menu.querySelectorAll("button, span")) {
      if (el.tagName === "SPAN" && /^\d+ \/ \d+$/.test(el.textContent ?? "")) order.push("Pages");
      const label = el.getAttribute("aria-label");
      if (el.tagName === "BUTTON" && label) {
        if (label === "Split into pages") order.push(label);
        // Only the toolbar's own slot buttons (not a menu row inside a dropdown).
        if (SLOTS.includes(label) && !el.closest("[data-cogs-stub='Menu']")) {
          order.push((el as HTMLButtonElement).disabled ? `${label} (off)` : label);
        }
      }
    }
    view.unmount();
    return order;
  };

  const rect = (id: string, attrs: Record<string, unknown> = {}) =>
    new Konva.Rect({ id, type: "RECT", width: 10, height: 10, ...attrs });

  /** What a plain unlinked, unattached item shows: Lock needs a sheet, Customize needs a tag. */
  const PLAIN = ["Link", "Comments", "Lock (off)", "Customize (off)", "More actions"];

  it("sheet: the five slots first, then the page indicator and Split", () => {
    const sheet = new Konva.Group({
      id: "s",
      type: "FILE_URL",
      name: "FILE_URL",
      PDFCurrentPage: 1,
      PDFMaxPages: 3,
    });
    expect(visibleOrder([sheet])).toEqual([
      "Link",
      "Comments",
      "Lock",
      "Customize (off)",
      "More actions",
      "Pages",
      "Split into pages",
    ]);
  });

  it.each([
    ["diagram annotation box", () => rect("a", { name: "drawing", parentFileId: "s" })],
    ["asset-linked rectangle", () => rect("b", { coreAssetExternalId: "asset-1" })],
    ["line", () => new Konva.Line({ id: "d", type: "LINE", points: [0, 0, 5, 5] })],
    ["path", () => new Konva.Line({ id: "e", type: "LINE", points: [0, 0, 5, 5, 9, 1] })],
    ["circle", () => new Konva.Circle({ id: "f", type: "CIRCLE", radius: 5 })],
  ])("%s: the same five slots in the same places", (_name, make) => {
    expect(visibleOrder([make()])).toEqual(PLAIN);
  });

  it("time series tag: Customize is on (the unit), in the same slot", () => {
    expect(visibleOrder([rect("c", { coreTimeseriesExternalId: "ts-1" })])).toEqual([
      "Link",
      "Comments",
      "Lock (off)",
      "Customize",
      "More actions",
    ]);
  });

  it("locked shape: Unlock in the Lock slot", () => {
    expect(visibleOrder([rect("g", { locked: true })])[2]).toMatch(/^Unlock/);
  });

  it("text and image: the same five slots", () => {
    expect(visibleOrder([new Konva.Text({ id: "t", type: "TEXT", text: "x" })])).toEqual(PLAIN);
    expect(
      visibleOrder([new Konva.Rect({ id: "img", type: "IMAGE", width: 4, height: 4 })])
    ).toEqual(PLAIN);
  });

  it("a drawing wrapper group keeps the Link slot, disabled", () => {
    expect(visibleOrder([new Konva.Group({ id: "w", type: "GROUP" })]).slice(0, 2)).toEqual([
      "Link (off)",
      "Comments",
    ]);
  });

  it("multi-selection: the same five slots", () => {
    expect(
      visibleOrder([rect("m1"), new Konva.Text({ id: "m2", type: "TEXT", text: "x" })])
    ).toEqual(PLAIN);
  });

  it("viewer: the same five slots; what a viewer can't use is disabled in place", () => {
    ornate.setReadOnly(true);
    expect(visibleOrder([rect("v")])).toEqual([
      "Link (off)",
      "Comments",
      "Lock (off)",
      "Customize (off)",
      "More actions",
    ]);
  });
});

describe("Open in Search labels", () => {
  it("come from one sentence-case helper", () => {
    expect(cdfResourceAriaLabel({ type: "asset", externalId: "a" })).toBe("Open asset in Search");
    expect(cdfResourceAriaLabel({ type: "timeSeries", externalId: "a" })).toBe(
      "Open time series in Search"
    );
    expect(cdfResourceAriaLabel({ type: "file", externalId: "a" })).toBe("Open file in Search");
  });
});

describe("top bar order", () => {
  it("is Comments, Reports, Download, Share, More, save status, Save, Atlas, avatar", () => {
    const all: BlueprintActionAvailability = {
      download: true,
      share: true,
      rename: true,
      duplicate: true,
      delete: true,
      restore: false,
      deletePermanently: false,
    };
    renderWithProviders(
      <TopBar
        title="Plan"
        lastSavedAt={new Date()}
        actions={
          <>
            <button type="button" aria-label="Open comments" />
            <button type="button" aria-label="Open reports" />
            <BlueprintActions availability={all} onAction={vi.fn()} />
          </>
        }
        saveButton={<button type="button">Save</button>}
        trailingActions={<button type="button" aria-label="Atlas" />}
      />,
      { user: { email: "ann.lee@example.com", role: "editor" } }
    );
    const labelOf = (el: Element) => el.getAttribute("aria-label") ?? el.textContent?.trim() ?? "";
    const wanted = [
      "Open comments",
      "Open reports",
      "Download",
      "Share",
      "More actions",
      "Saved just now",
      "Save",
      "Atlas",
      "ann.lee@example.com",
    ];
    const header = screen.getByRole("banner");
    const seen = [...header.querySelectorAll("button, span, div")]
      .map(labelOf)
      .filter((l) => wanted.includes(l));
    expect([...new Set(seen)]).toEqual(wanted);
  });
});

describe("one overflow icon", () => {
  const dots = (container: HTMLElement) => ({
    horizontal: container.querySelectorAll("svg.tabler-icon-dots").length,
    vertical: container.querySelectorAll("svg.tabler-icon-dots-vertical").length,
  });

  it("the shape menus use the cogs EllipsisHorizontal, which is the Tabler dots icon", () => {
    expect(ICON_GLYPHS.EllipsisHorizontal).toBe(IconDots);
    expect(
      shapeActionButton({ label: "More actions", icon: "EllipsisHorizontal" }).type
    ).toBeDefined();
  });

  it("the blueprint top bar menu", () => {
    const { container } = renderWithProviders(
      <BlueprintActions
        availability={{
          download: false,
          share: false,
          rename: true,
          duplicate: true,
          delete: true,
          restore: false,
          deletePermanently: false,
        }}
        onAction={vi.fn()}
      />
    );
    expect(dots(container)).toEqual({ horizontal: 1, vertical: 0 });
  });

  it("the reports sidebar rows", () => {
    const { container } = renderWithProviders(
      <ReportsSidebar
        reports={[row()]}
        isLoading={false}
        selectedId={null}
        draftActive={false}
        searchQuery=""
        onSearchChange={vi.fn()}
        onSelectReport={vi.fn()}
        onCreateNew={vi.fn()}
        createDisabled={false}
        onDownloadReport={vi.fn()}
        onDeleteReport={vi.fn()}
      />
    );
    expect(dots(container)).toEqual({ horizontal: 1, vertical: 0 });
  });
});

function row(overrides: Partial<SavedBlueprintReport> = {}): SavedBlueprintReport {
  return {
    id: "r1",
    name: "Report Alpha",
    markdown: "",
    blueprintExternalId: "bp1",
    blueprintName: "Bridge Unit",
    savedAt: "2025-06-15T12:00:00.000Z",
    savedByEmail: "alice@test.com",
    ...overrides,
  };
}

describe("Reports menus", () => {
  it("page row menu: Open first, Download as PDF, separator, danger Delete", async () => {
    vi.mocked(useSavedReports).mockReturnValue({ data: [row()], isLoading: false } as never);
    const user = userEvent.setup();
    const { container } = renderWithProviders(<ReportsPage />, {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });
    expect(dotsIn(container)).toBe(1);
    await user.click(screen.getByRole("button", { name: "Report actions" }));
    const items = await screen.findAllByRole("menuitem");
    expect(items.map((i) => i.textContent)).toEqual(["Open", "Download as PDF", "Delete"]);
    expect(items[2].className).toContain("text-red-600");
    const separators = screen.getAllByRole("separator");
    expect(separators).toHaveLength(1);
    expect(
      items[1].compareDocumentPosition(separators[0]) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(
      separators[0].compareDocumentPosition(items[2]) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
  });

  const sidebar = (handlers: { download?: boolean; remove?: boolean }) =>
    renderWithProviders(
      <ReportsSidebar
        reports={[row()]}
        isLoading={false}
        selectedId={null}
        draftActive={false}
        searchQuery=""
        onSearchChange={vi.fn()}
        onSelectReport={vi.fn()}
        onCreateNew={vi.fn()}
        createDisabled={false}
        onDownloadReport={handlers.download ? vi.fn() : undefined}
        onDeleteReport={handlers.remove ? vi.fn() : undefined}
      />
    );

  it("sidebar menu: Download as PDF, separator, danger Delete", () => {
    const { container } = sidebar({ download: true, remove: true });
    const menu = container.querySelector("[data-cogs-stub='Dropdown']")?.lastElementChild;
    expect(rowsOf(menu as Element)).toEqual(["", "---", ""]);
    const items = menu?.querySelectorAll("[data-cogs-stub='Menu.Item']") ?? [];
    expect([...items].map((i) => i.textContent)).toEqual(["Download as PDF", "Delete"]);
    expect(items[1]).toHaveAttribute("data-destructive", "true");
  });

  it("sidebar menu: no separator when only one item exists", () => {
    const { container } = sidebar({ remove: true });
    expect(container.querySelector("hr")).toBeNull();
    const only = sidebar({ download: true });
    expect(only.container.querySelectorAll("hr")).toHaveLength(0);
  });
});

function dotsIn(container: HTMLElement) {
  return container.querySelectorAll("svg.tabler-icon-dots").length;
}
