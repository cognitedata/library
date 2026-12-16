import { AssetCard } from "@/Blueprint/AssetCard/AssetCard";
import { PinnedShapeCardHeaderActions } from "@/Blueprint/Blueprint/PinnedShapeCardHeaderActions";
import { Inspector } from "@/Blueprint/Inspector/Inspector";
import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { LOCKED_REASON } from "@/ornate/lock/frozen";
import { CogniteOrnate } from "@/ornate/ornate";
import { selectedShapesAtom } from "@/ornate/state";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import {
  type RenderWithProvidersOptions,
  renderWithProviders,
} from "@/test-utils/renderWithProviders";
import type { Asset, Timeseries } from "@cognite/sdk";
import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import Konva from "konva";
import type { ReactNode } from "react";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ShapeLinkPopover } from "./ShapeLinkPopover";
import { PANEL_ACTION_MENU_CLASS } from "./elements";
import { NOTHING_LINKED_REASON } from "./link-panel-model";

// The global cogs stub renders every dropdown open; this one opens on a click of its button and
// closes through `hide`, like the real one, so the tests see what a user sees.
vi.mock("@cognite/cogs.js", async (importOriginal) => {
  const actual = await importOriginal<Record<string, unknown>>();
  const { createElement, useState } = await import("react");
  type Instance = { hide: () => void };
  function Dropdown(props: {
    children?: ReactNode;
    content?: ReactNode;
    onShow?: (instance: Instance) => void;
    onMount?: (instance: Instance) => void;
    onHidden?: (instance: Instance) => void;
  }) {
    const [shown, setShown] = useState(false);
    const instance: Instance = {
      hide: () => {
        setShown(false);
        props.onHidden?.(instance);
      },
    };
    const toggle = () => {
      if (shown) return instance.hide();
      setShown(true);
      props.onShow?.(instance);
      props.onMount?.(instance);
    };
    return createElement(
      "div",
      { "data-testid": "dropdown" },
      createElement("div", { onClick: toggle }, props.children),
      shown ? props.content : null
    );
  }
  return { ...actual, Dropdown };
});

// No CDF: a stand-in resource search, and the card's data hooks answer empty.
vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    resourceType,
    inputId,
    setSelectedResource,
  }: {
    resourceType: "ASSET" | "TIMESERIES";
    inputId?: string;
    setSelectedResource: (resource: Asset | Timeseries) => void;
  }) => (
    <>
      <input id={inputId} aria-label={`search ${resourceType}`} />
      <button
        type="button"
        onClick={() =>
          setSelectedResource(
            resourceType === "ASSET"
              ? ({ externalId: "pump-2", name: "Pump 2", id: 2 } as Asset)
              : ({ externalId: "ts-1", name: "Flow", unit: "m3/h" } as Timeseries)
          )
        }
      >
        Pick {resourceType}
      </button>
    </>
  ),
}));
vi.mock("@/Blueprint/hooks/useQuery/useViewPropertiesQuery", () => ({
  useViewPropertiesQuery: () => ({ data: [], isLoading: false }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => ({ data: [] }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useAssetCardQuery", () => ({
  useAssetDetailsQuery: () => ({ data: undefined, isLoading: false }),
  useAssetTimeSeriesQuery: () => ({ data: [], isLoading: false }),
  useAssetSparklineQuery: () => ({ data: [], isLoading: false, error: null }),
}));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(() => "t"), hideToast: vi.fn() }),
}));

const EDITOR: RenderWithProvidersOptions = {
  mockClient: createMockCogniteClient({ project: "p" }),
  user: { email: "editor@test.com", role: "editor" },
  blueprintService: {
    getAccessRights: () => "WRITE",
  } as unknown as ServiceContextType["blueprintService"],
};

describe("ShapeLinkPanel", () => {
  let ornate: CogniteOrnate;
  let drawing: Konva.Rect;
  let other: Konva.Rect;
  let openSpy: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    mountOrnateContainer("shape-link-panel");
    ornate = new CogniteOrnate({ container: "#shape-link-panel" });
    const drawn = (id: string, extra: Record<string, unknown> = {}) =>
      new Konva.Rect({
        id,
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        width: 40,
        height: 20,
        stroke: "black",
        strokeWidth: 8,
        ...extra,
      });
    drawing = drawn("drawn-1", {
      coreAssetExternalId: "pump-1",
      coreAssetName: "Pump 1",
      manualLink: "asset",
      links: [{ name: "Docs", url: "https://docs.example" }],
    });
    other = drawn("drawn-2");
    ornate.layers.main.add(drawing, other);
    ornate.history.rebase();
    openSpy = vi.spyOn(window, "open").mockImplementation(() => null);
  });

  afterEach(() => {
    openSpy.mockRestore();
    vi.restoreAllMocks();
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const withBlueprint = (children: ReactNode, selection: Konva.Node[] = []) => (
    <RecoilRoot
      initializeState={({ set }) => {
        set(selectedShapesAtom, selection);
        set(activeBlueprintAtom, {
          externalId: "bp-1",
          name: "BP",
          createdBy: { role: "editor" },
          lastOpened: Date.now(),
          nonPDFFiles: [],
          ornateShapes: [],
          timeSeriesTags: [],
          ruleGroups: [],
          shapeRuleGroups: {},
        });
      }}
    >
      <BlueprintContext.Provider
        value={{ ...blueprintContextDefaultValue, ornateViewer: { current: ornate } }}
      >
        {children}
      </BlueprintContext.Provider>
    </RecoilRoot>
  );

  /** What Blueprint renders as the selection toolbar's Link control. */
  const renderToolbar = (nodes: Konva.Node[] = [drawing], canEdit = true) =>
    renderWithProviders(
      withBlueprint(<ShapeLinkPopover ornate={ornate} nodes={nodes} canEdit={canEdit} />),
      EDITOR
    );

  /** A pinned asset card of the drawing, with the header Blueprint gives it. */
  const renderCard = () =>
    renderWithProviders(
      withBlueprint(
        <AssetCard
          assetExternalId="pump-1"
          assetName="Pump 1"
          position={{ x: 0, y: 0 }}
          onClose={vi.fn()}
          headerActions={({ onChooseFields }) => (
            <PinnedShapeCardHeaderActions
              shapeId="drawn-1"
              ornateViewerRef={{ current: ornate }}
              canDelete
              canEdit
              resolveCommentCount={() => 0}
              deleteShapes={vi.fn()}
              onChooseFields={onChooseFields}
            />
          )}
        />
      ),
      EDITOR
    );

  const renderInspector = () =>
    renderWithProviders(withBlueprint(<Inspector onShapeClicked={vi.fn()} />, [drawing]), EDITOR);

  const openPopup = async (user: ReturnType<typeof userEvent.setup>) => {
    await user.click(screen.getByRole("button", { name: "Link" }));
    return screen.getByRole("region", { name: "Link" });
  };

  /** Every button of the panel, with the linked row's menu open. */
  const panelButtons = async (user: ReturnType<typeof userEvent.setup>, region: HTMLElement) => {
    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    return within(region)
      .getAllByRole("button")
      .map((button) => button.getAttribute("aria-label") || button.textContent?.trim());
  };

  const undoSteps = () => ornate.history.size.undo;

  it("shows the same rows and actions in the Inspector, the selection toolbar and the card header", async () => {
    const user = userEvent.setup();
    const expected = [
      "More link actions",
      "Change",
      "Switch to time series",
      "Open in Search",
      "Unlink",
      "Docs",
      "Edit link Docs",
      "Remove link Docs",
      "Add web link…",
    ];

    const inspector = renderInspector();
    const inspectorRegion = screen.getByRole("region", { name: "Link" });
    expect(within(inspectorRegion).getByText("Pump 1")).toBeInTheDocument();
    expect(within(inspectorRegion).getByText("pump-1")).toBeInTheDocument();
    expect(await panelButtons(user, inspectorRegion)).toEqual(expected);
    inspector.unmount();

    const toolbar = renderToolbar();
    const toolbarRegion = await openPopup(user);
    expect(within(toolbarRegion).getByText("pump-1")).toBeInTheDocument();
    expect(await panelButtons(user, toolbarRegion)).toEqual(expected);
    toolbar.unmount();

    renderCard();
    const cardRegion = await openPopup(user);
    expect(within(cardRegion).getByText("pump-1")).toBeInTheDocument();
    expect(await panelButtons(user, cardRegion)).toEqual(expected);
  });

  it("opens a fixed-width popup with menu-sized rows; the Inspector keeps its full-width rows", async () => {
    const user = userEvent.setup();
    const toolbar = renderToolbar();
    await openPopup(user);
    const popup = screen.getByRole("dialog", { name: "Link" });
    expect(popup.classList.contains("w-72")).toBe(true);
    expect(popup.classList.contains("p-1")).toBe(true);
    expect(popup.classList.contains("w-80")).toBe(false);
    const popupRow = within(popup).getByRole("button", { name: "Add web link…" });
    expect(popupRow.classList.contains(PANEL_ACTION_MENU_CLASS)).toBe(true);
    toolbar.unmount();

    renderInspector();
    const inspectorRow = within(screen.getByRole("region", { name: "Link" })).getByRole("button", {
      name: "Add web link…",
    });
    expect(inspectorRow.classList.contains(PANEL_ACTION_MENU_CLASS)).toBe(false);
  });

  it("keeps Link in its slot, disabled, for a viewer with nothing linked (no empty popup)", () => {
    const plain = new Konva.Rect({ id: "plain-1", type: "RECT", width: 10, height: 10 });
    ornate.layers.main.add(plain);
    renderToolbar([plain], false);
    expect(screen.getByRole("button", { name: "Link" })).toBeDisabled();
    expect(document.querySelector("[data-disabled-reason]")).toHaveAttribute(
      "data-disabled-reason",
      NOTHING_LINKED_REASON
    );
  });

  it("reaches the web links from the card header while the card is open, one undo step per edit", async () => {
    const user = userEvent.setup();
    renderCard();
    // The card header's Link is the panel, not only an "Open in Search" shortcut.
    const region = await openPopup(user);

    await user.click(within(region).getByRole("button", { name: "Docs" }));
    expect(openSpy).toHaveBeenCalledWith("https://docs.example", "_blank", "noopener,noreferrer");

    await user.click(within(region).getByRole("button", { name: "Add web link…" }));
    await user.type(within(region).getByPlaceholderText("Name"), "Manual");
    await user.type(within(region).getByPlaceholderText("URL"), "manual.example{Enter}");
    expect(drawing.attrs.links).toEqual([
      { name: "Docs", url: "https://docs.example" },
      { name: "Manual", url: "https://manual.example" },
    ]);
    expect(undoSteps()).toBe(1);
    expect(within(region).getByRole("button", { name: "Manual" })).toBeInTheDocument();

    await user.click(within(region).getByRole("button", { name: "Remove link Docs" }));
    expect(drawing.attrs.links).toEqual([{ name: "Manual", url: "https://manual.example" }]);
    expect(undoSteps()).toBe(2);

    // Undo puts the list back, and the open panel shows it.
    ornate.history.undo();
    expect(drawing.attrs.links).toHaveLength(2);
    expect(await within(region).findByRole("button", { name: "Docs" })).toBeInTheDocument();
  });

  it("changes, switches and unlinks from the toolbar, one undo step each", async () => {
    // Edits seconds apart: the history folds quick repeats of one kind of edit into one step.
    let clock = 0;
    vi.spyOn(Date, "now").mockImplementation(() => {
      clock += 5000;
      return clock;
    });
    const user = userEvent.setup();
    renderToolbar();
    const region = await openPopup(user);

    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    await user.click(within(region).getByRole("button", { name: "Change" }));
    await user.click(within(region).getByRole("button", { name: "Pick ASSET" }));
    expect(drawing.attrs.coreAssetExternalId).toBe("pump-2");
    expect(undoSteps()).toBe(1);

    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    await user.click(within(region).getByRole("button", { name: "Switch to time series" }));
    await user.click(within(region).getByRole("button", { name: "Pick TIMESERIES" }));
    expect(drawing.attrs.coreTimeseriesExternalId).toBe("ts-1");
    expect(drawing.attrs.coreAssetExternalId).toBeUndefined();
    expect(undoSteps()).toBe(2);

    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    await user.click(within(region).getByRole("button", { name: "Unlink" }));
    expect(drawing.attrs.coreTimeseriesExternalId).toBeUndefined();
    expect(drawing.attrs.manualLink).toBeUndefined();
    expect(undoSteps()).toBe(3);
    expect(within(region).getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();

    ornate.history.undo();
    expect(drawing.attrs.coreTimeseriesExternalId).toBe("ts-1");
    ornate.history.undo();
    expect(drawing.attrs.coreAssetExternalId).toBe("pump-2");
    ornate.history.undo();
    expect(drawing.attrs.coreAssetExternalId).toBe("pump-1");
  });

  it("links text to an asset or a time series from the toolbar, one undo step each", async () => {
    let clock = 0;
    vi.spyOn(Date, "now").mockImplementation(() => {
      clock += 5000;
      return clock;
    });
    const text = new Konva.Text({ id: "label-1", type: "TEXT", text: "time series" });
    ornate.layers.main.add(text);
    ornate.history.rebase();
    const user = userEvent.setup();
    renderToolbar([text]);
    const region = await openPopup(user);

    expect(within(region).getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
    expect(
      within(region).getByRole("button", { name: "Link to time series…" })
    ).toBeInTheDocument();

    await user.click(within(region).getByRole("button", { name: "Link to time series…" }));
    await user.click(within(region).getByRole("button", { name: "Pick TIMESERIES" }));
    expect(text.attrs.coreTimeseriesExternalId).toBe("ts-1");
    expect(text.attrs.text).toBe("time series");
    expect(undoSteps()).toBe(1);

    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    await user.click(within(region).getByRole("button", { name: "Unlink" }));
    expect(text.attrs.coreTimeseriesExternalId).toBeUndefined();
    expect(undoSteps()).toBe(2);
    ornate.history.undo();
    expect(text.attrs.coreTimeseriesExternalId).toBe("ts-1");
  });

  it("offers an image only the asset link", async () => {
    const image = new Konva.Rect({ id: "img-1", type: "IMAGE", width: 20, height: 20 });
    ornate.layers.main.add(image);
    ornate.history.rebase();
    const user = userEvent.setup();
    renderToolbar([image]);
    const region = await openPopup(user);

    expect(within(region).getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
    expect(within(region).queryByRole("button", { name: "Link to time series…" })).toBeNull();
    expect(within(region).getByRole("button", { name: "Add web link…" })).toBeInTheDocument();
  });

  it("opens the linked asset in Search", async () => {
    const user = userEvent.setup();
    renderToolbar();
    const region = await openPopup(user);
    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    await user.click(within(region).getByRole("button", { name: "Open in Search" }));
    expect(openSpy).toHaveBeenCalledWith(
      expect.stringContaining("pump-1"),
      "_blank",
      "noopener,noreferrer"
    );
  });

  it("shows a viewer what is linked and lets them open it, with no edit actions", async () => {
    const user = userEvent.setup();
    renderToolbar([drawing], false);
    const region = await openPopup(user);

    expect(await panelButtons(user, region)).toEqual([
      "More link actions",
      "Open in Search",
      "Docs",
    ]);
    await user.click(within(region).getByRole("button", { name: "Docs" }));
    expect(openSpy).toHaveBeenCalledWith("https://docs.example", "_blank", "noopener,noreferrer");
  });

  it("disables the edit actions of a locked item and says why", async () => {
    const user = userEvent.setup();
    drawing.setAttr("locked", true);
    renderToolbar();
    const region = await openPopup(user);
    await user.click(within(region).getByRole("button", { name: "More link actions" }));

    for (const name of [
      "Change",
      "Switch to time series",
      "Unlink",
      "Add web link…",
      "Edit link Docs",
      "Remove link Docs",
    ]) {
      const button = within(region).getByRole("button", { name });
      expect(button).toBeDisabled();
      expect(button.closest("[data-disabled-reason]")).toHaveAttribute(
        "data-disabled-reason",
        LOCKED_REASON
      );
    }
    expect(within(region).getByRole("button", { name: "Open in Search" })).toBeEnabled();
    expect(within(region).getByRole("button", { name: "Docs" })).toBeEnabled();
  });

  it("links and unlinks a multi-selection from the toolbar, one undo step each", async () => {
    const user = userEvent.setup();
    renderToolbar([drawing, other]);
    const region = await openPopup(user);
    expect(within(region).getByText("1 of 2 linked")).toBeInTheDocument();
    // Web links are listed for one item only.
    expect(within(region).queryByRole("button", { name: "Docs" })).not.toBeInTheDocument();

    await user.click(within(region).getByRole("button", { name: "Link selected to asset…" }));
    await user.click(within(region).getByRole("button", { name: "Pick ASSET" }));
    expect(drawing.attrs.coreAssetExternalId).toBe("pump-2");
    expect(other.attrs.coreAssetExternalId).toBe("pump-2");
    expect(undoSteps()).toBe(1);
    expect(within(region).getByText("2 of 2 linked")).toBeInTheDocument();

    await user.click(within(region).getByRole("button", { name: "Unlink selected" }));
    expect(drawing.attrs.coreAssetExternalId).toBeUndefined();
    expect(other.attrs.coreAssetExternalId).toBeUndefined();
    expect(undoSteps()).toBe(2);
  });

  it("closes the search on the first Escape and the popup on the next", async () => {
    const user = userEvent.setup();
    renderToolbar([other]);
    const region = await openPopup(user);
    expect(region.closest("[role='dialog']")).toHaveAttribute("aria-label", "Link");

    await user.click(within(region).getByRole("button", { name: "Link to asset…" }));
    expect(screen.getByLabelText("search ASSET")).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(screen.queryByLabelText("search ASSET")).not.toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Link" })).toBeInTheDocument();

    await user.keyboard("{Escape}");
    expect(screen.queryByRole("region", { name: "Link" })).not.toBeInTheDocument();
  });

  it("names a new link after its host and only opens http(s) addresses", async () => {
    const user = userEvent.setup();
    other.setAttr("links", [
      { name: "Bare", url: "google.com" },
      { name: "Bad", url: "javascript:alert(1)" },
    ]);
    renderToolbar([other]);
    const region = await openPopup(user);

    await user.click(within(region).getByRole("button", { name: "Bare" }));
    expect(openSpy).toHaveBeenCalledWith("https://google.com", "_blank", "noopener,noreferrer");
    openSpy.mockClear();
    await user.click(within(region).getByRole("button", { name: "Bad" }));
    expect(openSpy).not.toHaveBeenCalled();

    await user.click(within(region).getByRole("button", { name: "Add web link…" }));
    await user.type(within(region).getByPlaceholderText("URL"), "example.org{Enter}");
    expect(other.attrs.links.at(-1)).toEqual({ name: "example.org", url: "https://example.org" });
  });

  it("opens a time series in Search and offers to switch it to an asset", async () => {
    const user = userEvent.setup();
    other.setAttrs({
      coreTimeseriesExternalId: "ts-9",
      coreTimeseriesName: "Flow 9",
      manualLink: "timeseries",
    });
    renderToolbar([other]);
    const region = await openPopup(user);
    expect(within(region).getByText("Flow 9")).toBeInTheDocument();
    await user.click(within(region).getByRole("button", { name: "More link actions" }));
    expect(within(region).getByRole("button", { name: "Switch to asset" })).toBeEnabled();
    await user.click(within(region).getByRole("button", { name: "Open in Search" }));
    expect(openSpy).toHaveBeenCalledWith(
      expect.stringContaining("ts-9"),
      "_blank",
      "noopener,noreferrer"
    );
  });

  it("uses the configured asset space when the search hands back none", async () => {
    const user = userEvent.setup();
    renderToolbar([other]);
    const region = await openPopup(user);
    await user.click(within(region).getByRole("button", { name: "Link to asset…" }));
    await user.click(within(region).getByRole("button", { name: "Pick ASSET" }));
    expect(other.attrs.coreAssetSpace).toBe(getAppSettingsFromNode().Asset?.space);
  });
});
