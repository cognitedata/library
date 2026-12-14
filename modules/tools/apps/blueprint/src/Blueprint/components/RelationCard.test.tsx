import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import { readStoredCardFieldChoices } from "@/Blueprint/utils/card-field-storage";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RelationCard } from "./RelationCard";

// Static URL builder utility; stubbed to return a deterministic URL without reading window location.
vi.mock("@/utils/fusionUrl", () => ({
  generateDmsInstanceSearchUrl: vi.fn(() => "https://fusion.example/search"),
}));

// Consumed via a direct hook import; stubbed so the test controls card field visibility and preferences.
vi.mock("@/Blueprint/hooks/useCardFieldPreferences", () => ({
  useCardFieldPreferences: vi.fn(() => ({
    visibleFields: ["externalId", "name", "description"],
    toggleField: vi.fn(),
    isToggleBlocked: vi.fn(),
    showPicker: false,
    setShowPicker: vi.fn(),
  })),
}));

const sampleInstances = [
  {
    externalId: "wo-1",
    space: "cdf_cdm",
    version: 1,
    properties: { name: "Work order A", description: "Pump repair" },
  },
  {
    externalId: "wo-2",
    space: "cdf_cdm",
    version: 1,
    properties: { name: "Work order B", description: "Valve check" },
  },
];

describe("RelationCard", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(useCardFieldPreferences).mockReturnValue({
      visibleFields: ["externalId", "name", "description"],
      toggleField: vi.fn(),
      isToggleBlocked: vi.fn(),
      showPicker: false,
      setShowPicker: vi.fn(),
    });
    localStorage.clear();
  });

  it("shows loading state and unknown asset fallback", () => {
    renderWithProviders(<RelationCard viewName="WorkOrder" instances={[]} isLoading={true} />);
    expect(screen.getByText("Unknown asset")).toBeInTheDocument();
    expect(screen.getByText("Loading...")).toBeInTheDocument();
  });

  it("shows empty state when not loading and no instances", () => {
    renderWithProviders(<RelationCard viewName="WorkOrder" instances={[]} assetName="Pump 101" />);
    expect(screen.getByText("Pump 101")).toBeInTheDocument();
    expect(screen.getByText("No instances found")).toBeInTheDocument();
  });

  it("filters rows by search text", async () => {
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    expect(screen.getByText("Work order A")).toBeInTheDocument();
    expect(screen.getByText("Work order B")).toBeInTheDocument();

    await userEvent.type(screen.getByPlaceholderText("Search..."), "valve");
    expect(screen.queryByText("Work order A")).not.toBeInTheDocument();
    expect(screen.getByText("Work order B")).toBeInTheDocument();
  });

  it("lets the user select and copy the card's text without moving the card", () => {
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    const title = screen.getByText("Pump 101");
    const card = title.closest("[data-native-select]") as HTMLElement;
    expect(card).toHaveAttribute("tabindex", "-1");
    expect(getComputedStyle(card).userSelect).toBe("text");
    expect(getComputedStyle(title).userSelect).toBe("text");

    const before = card.getBoundingClientRect();
    fireEvent.pointerDown(title, { button: 0, clientX: 50, clientY: 50, pointerId: 1 });
    fireEvent.pointerMove(title, { clientX: 150, clientY: 150, pointerId: 1 });
    fireEvent.pointerUp(title, { pointerId: 1 });
    expect(localStorage.getItem("relation-card-position")).toBeNull();
    expect(card.getBoundingClientRect()).toEqual(before);

    fireEvent.pointerDown(screen.getByText("Pump repair"), { button: 0 });
    expect(card).toHaveFocus();
  });

  it("tells the picker which card it changes", () => {
    vi.mocked(useCardFieldPreferences).mockReturnValue({
      visibleFields: ["externalId", "name"],
      toggleField: vi.fn(),
      isToggleBlocked: vi.fn(),
      showPicker: true,
      setShowPicker: vi.fn(),
    });
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    expect(screen.getByText("Visible Columns")).toBeInTheDocument();
    expect(screen.getByText("Relation card · WorkOrder")).toBeInTheDocument();
  });

  it("calls onClose when close button is clicked", async () => {
    const onClose = vi.fn();
    renderWithProviders(
      <RelationCard
        viewName="WorkOrder"
        instances={sampleInstances}
        assetName="Pump 101"
        onClose={onClose}
      />
    );
    await userEvent.click(screen.getByTitle("Close card"));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("sorts column when header is clicked and highlights matching rows", async () => {
    renderWithProviders(
      <RelationCard
        viewName="WorkOrder"
        instances={sampleInstances}
        highlightedExternalIds={["wo-2"]}
        relationView={{ space: "s", externalId: "WorkOrder", version: "v1" }}
      />
    );

    await userEvent.click(screen.getByRole("button", { name: "name" }));
    expect(screen.getByText("↑")).toBeInTheDocument();

    const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);
    await userEvent.click(screen.getAllByTitle("Open in Search")[0]);
    expect(openSpy).toHaveBeenCalled();
    openSpy.mockRestore();
  });

  it("handles non-array instances prop as empty list", () => {
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={null as never} assetName="Pump 101" />
    );
    expect(screen.getByText("No instances found")).toBeInTheDocument();
  });

  it("shows singular item count in header", () => {
    renderWithProviders(
      <RelationCard
        viewName="WorkOrder"
        instances={sampleInstances.slice(0, 1)}
        assetName="Pump 101"
      />
    );
    expect(screen.getByText("WorkOrder")).toBeInTheDocument();
    const meta = screen.getByText("WorkOrder").parentElement;
    expect(meta?.textContent).toContain("1 item");
  });

  it("toggles sort to descending on repeated header click", async () => {
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    const nameHeader = screen.getByRole("button", { name: "name" });
    await userEvent.click(nameHeader);
    await userEvent.click(nameHeader);
    expect(screen.getByText("↓")).toBeInTheDocument();
  });

  it("ignores invalid stored card position JSON", () => {
    localStorage.setItem("relation-card-position", "not-json");
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    expect(screen.getByText("Pump 101")).toBeInTheDocument();
  });

  it("renders placeholder for empty table cells", () => {
    const instancesWithEmpty = [
      {
        externalId: "wo-empty",
        space: "cdf_cdm",
        version: 1,
        properties: {
          name: "WO with missing desc",
          description: "",
        },
      },
    ];

    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={instancesWithEmpty} assetName="Pump 101" />
    );

    expect(screen.getByText("WO with missing desc")).toBeInTheDocument();
    expect(screen.getByText("—")).toBeInTheDocument();
  });

  it("opens column picker when showPicker is enabled", () => {
    vi.mocked(useCardFieldPreferences).mockReturnValue({
      visibleFields: ["externalId", "name", "description"],
      toggleField: vi.fn(),
      isToggleBlocked: vi.fn(),
      showPicker: true,
      setShowPicker: vi.fn(),
    });
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    expect(screen.getByText("Visible Columns")).toBeInTheDocument();
  });

  it("repositions card on header drag and persists to localStorage", () => {
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    const header = screen.getByText("Pump 101").closest("div")!.parentElement!;
    fireEvent.pointerDown(header, { button: 0, clientX: 100, clientY: 100, pointerId: 1 });
    fireEvent.pointerMove(header, { clientX: 160, clientY: 140, pointerId: 1 });
    fireEvent.pointerUp(header, { pointerId: 1 });
    expect(localStorage.getItem("relation-card-position")).toContain('"x"');
  });

  it("restores stored card position from localStorage", () => {
    localStorage.setItem("relation-card-position", JSON.stringify({ x: 80, y: 120 }));
    renderWithProviders(
      <RelationCard viewName="WorkOrder" instances={sampleInstances} assetName="Pump 101" />
    );
    expect(screen.getByText("Pump 101")).toBeInTheDocument();
  });

  it("shows cells with the card formatter and sorts numbers by value", async () => {
    vi.mocked(useCardFieldPreferences).mockReturnValue({
      visibleFields: ["externalId", "priority", "done", "meta"],
      toggleField: vi.fn(),
      isToggleBlocked: vi.fn(),
      showPicker: false,
      setShowPicker: vi.fn(),
    });
    renderWithProviders(
      <RelationCard
        viewName="WorkOrder"
        instances={[
          {
            externalId: "wo-1",
            space: "s",
            version: 1,
            properties: { priority: 10, done: true, meta: { a: 1 } },
          },
          {
            externalId: "wo-2",
            space: "s",
            version: 1,
            properties: { priority: 9, done: false, meta: ["x", true] },
          },
        ]}
      />
    );
    expect(screen.getByText("Yes")).toBeInTheDocument();
    expect(screen.getByText("No")).toBeInTheDocument();
    expect(screen.getByText('{"a":1}')).toBeInTheDocument();
    expect(screen.getByText("x, Yes")).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: "priority" }));
    const ids = screen.getAllByText(/^wo-\d$/).map((cell) => cell.textContent);
    expect(ids).toEqual(["wo-2", "wo-1"]);
  });

  describe("column choices", () => {
    const view = { space: "s", externalId: "WorkOrder", version: "v1" };

    beforeEach(async () => {
      const actual = await vi.importActual<
        typeof import("@/Blueprint/hooks/useCardFieldPreferences")
      >("@/Blueprint/hooks/useCardFieldPreferences");
      vi.mocked(useCardFieldPreferences).mockImplementation(actual.useCardFieldPreferences);
    });

    const openPicker = () => userEvent.click(screen.getByTitle("Toggle column picker"));
    const headers = () =>
      screen
        .getAllByRole("button")
        .filter((button) => button.classList.contains("cell"))
        .map((button) => button.textContent?.replace(/[↑↓]/, ""));

    it("lets a default column be hidden, and remembers it", async () => {
      const { unmount } = renderWithProviders(
        <RelationCard viewName="WorkOrder" instances={sampleInstances} relationView={view} />
      );
      expect(headers()).toEqual(["externalId", "name", "description"]);

      await openPicker();
      await userEvent.click(screen.getByRole("checkbox", { name: "description" }));
      expect(headers()).toEqual(["externalId", "name"]);
      expect(readStoredCardFieldChoices("relation-card-columns:s/WorkOrder")).toEqual({
        description: false,
      });
      unmount();

      renderWithProviders(
        <RelationCard viewName="WorkOrder" instances={sampleInstances} relationView={view} />
      );
      expect(headers()).toEqual(["externalId", "name"]);
    });

    it("keeps the last visible column and says why", async () => {
      renderWithProviders(
        <RelationCard
          viewName="WorkOrder"
          instances={sampleInstances}
          relationView={view}
          displayColumns={["name"]}
        />
      );
      await openPicker();
      const name = screen.getByRole("checkbox", { name: "name" });
      expect(name).toBeDisabled();
      expect(name.closest("[data-disabled-reason]")).toHaveAttribute(
        "data-disabled-reason",
        "At least one column must stay visible"
      );
      await userEvent.click(name);
      expect(headers()).toEqual(["name"]);
      expect(screen.getByRole("checkbox", { name: "externalId" })).toBeEnabled();
    });
  });
});
