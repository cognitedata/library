import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { PopulateTimeSeriesModal } from "./PopulateTimeSeriesModal";

const populateState = {
  assetsWithTs: [] as Array<{
    shapeId: string;
    assetExternalId: string;
    assetSpace: string;
    assetName: string;
    timeseries: Array<{
      externalId: string;
      name?: string;
      description?: string;
      unit?: string;
      unitExternalId?: string;
      space: string;
    }>;
  }>,
  unlinkedTimeseries: [] as Array<{
    externalId: string;
    name?: string;
    description?: string;
    unit?: string;
    unitExternalId?: string;
    space: string;
  }>,
  isLoading: false,
  isLoadingLinked: false,
  isLoadingUnlinked: false,
  selections: [] as Array<{ shapeId: string; timeseries: { externalId: string; space: string } }>,
  isSelected: vi.fn(() => false),
  isOnCanvas: vi.fn<(ts: { externalId: string }) => boolean>(() => false),
  toggleItem: vi.fn(),
  selectAllForAsset: vi.fn(),
  deselectAllForAsset: vi.fn(),
  selectAllLinked: vi.fn(),
  deselectAllLinked: vi.fn(),
  selectAllUnlinked: vi.fn(),
  deselectAllUnlinked: vi.fn(),
  buildRuleGroups: vi.fn(() => ({ ruleGroups: [], shapeAssignments: {} })),
  preSelectFromRules: vi.fn(),
  resetSelections: vi.fn(),
};

// Consumed via direct hook import; stubbed so modal tests control selection state and actions.
vi.mock("@/Blueprint/hooks/usePopulateTimeSeries", () => ({
  usePopulateTimeSeries: () => populateState,
  UNLINKED_POPULATE_SHAPE_ID: "__unlinked__",
}));

const unitCatalogState = vi.hoisted(() => ({ catalog: new Map<string, string>() }));

// Consumed via a direct hook import; stubbed so the catalog is deterministic without CDF.
vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => unitCatalogState.catalog,
}));

const defaultProps = {
  isOpen: true,
  assetShapes: [{ shapeId: "shape-1", assetExternalId: "asset-1", assetName: "Pump" }],
  existingTsExternalIds: new Set<string>(),
  canvasTsTags: new Set<string>(),
  ruleTags: [] as string[],
  blueprintExternalId: "bp-1",
  listGlobalGroups: vi.fn(async () => []),
  listGlobalBundles: vi.fn(async () => []),
  onClose: vi.fn(),
  onConfirm: vi.fn(),
};

describe("PopulateTimeSeriesModal", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    populateState.isLoading = false;
    populateState.isLoadingLinked = false;
    populateState.isLoadingUnlinked = false;
    populateState.assetsWithTs = [];
    populateState.unlinkedTimeseries = [];
    populateState.selections = [];
    unitCatalogState.catalog = new Map();
    populateState.isSelected.mockReturnValue(false);
    populateState.isOnCanvas.mockReturnValue(false);
  });

  it("shows one Loading indicator per section while fetching", () => {
    populateState.isLoadingLinked = true;
    populateState.isLoadingUnlinked = true;
    renderWithProviders(
      <PopulateTimeSeriesModal {...defaultProps} ruleTags={["SITE_A.L4.CO.FN1"]} />
    );
    expect(screen.getAllByText("Loading…")).toHaveLength(2);
    expect(screen.queryByText("Fetching linked time series…")).not.toBeInTheDocument();
    expect(screen.getByTestId("populate-linked-section-body")).toBeInTheDocument();
    expect(screen.getByTestId("populate-unlinked-section-body")).toBeInTheDocument();
  });

  it("shows empty hint when no linked time series exist", () => {
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    expect(
      screen.getByText("No time series found linked to asset shapes on the blueprint.")
    ).toBeInTheDocument();
  });

  it("renders linked and unlinked section titles", () => {
    populateState.unlinkedTimeseries = [
      { externalId: "ts-unlinked", name: "SITE_A.L4.CO.FNNHP633", space: "cdf_cdm" },
    ];
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    expect(screen.getByText("Linked to asset on Blueprint")).toBeInTheDocument();
    expect(screen.getByText("Unlinked")).toBeInTheDocument();
    expect(screen.getByLabelText("About unlinked time series")).toBeInTheDocument();
    expect(screen.getByText("SITE_A.L4.CO.FNNHP633")).toBeInTheDocument();
    expect(screen.getByTestId("populate-linked-section-body")).toBeInTheDocument();
    expect(screen.getByTestId("populate-unlinked-section-body")).toBeInTheDocument();
  });

  it("shows the catalog symbol, else the unit text, next to each time series", () => {
    unitCatalogState.catalog = new Map([["temperature:deg_c", "°C"]]);
    populateState.unlinkedTimeseries = [
      {
        externalId: "ts-a",
        name: "Temp",
        space: "cdf_cdm",
        unit: "degC",
        unitExternalId: "temperature:deg_c",
      },
      { externalId: "ts-b", name: "Flow", space: "cdf_cdm", unit: "m3/h" },
      { externalId: "ts-c", name: "Level", space: "cdf_cdm" },
    ];
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    expect(screen.getByText("°C")).toBeInTheDocument();
    expect(screen.queryByText("degC")).not.toBeInTheDocument();
    expect(screen.getByText("m3/h")).toBeInTheDocument();
  });

  it("filters list by search text", async () => {
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump A",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
    ];

    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    await userEvent.type(screen.getByPlaceholderText("Search assets or time series…"), "flow");
    expect(screen.getByText("Flow")).toBeInTheDocument();
    expect(screen.queryByText("Pressure")).not.toBeInTheDocument();
  });

  it("disables confirm when nothing is selected", () => {
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    expect(screen.getByRole("button", { name: /Add to Blueprint/i })).toBeDisabled();
  });

  it("calls onConfirm when selections exist and confirm is clicked", async () => {
    const onConfirm = vi.fn();
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump A",
        timeseries: [{ externalId: "ts-1", name: "Pressure", space: "cdf_cdm" }],
      },
    ];
    populateState.selections = [
      { shapeId: "shape-1", timeseries: { externalId: "ts-1", space: "cdf_cdm" } },
    ];

    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} onConfirm={onConfirm} />);
    await userEvent.click(screen.getByRole("button", { name: /Add 1 time series/i }));
    expect(onConfirm).toHaveBeenCalledWith(
      expect.objectContaining({
        selections: expect.arrayContaining([expect.objectContaining({ shapeId: "shape-1" })]),
      })
    );
  });

  it("resets selections when modal opens", () => {
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} isOpen />);
    expect(populateState.resetSelections).toHaveBeenCalled();
  });

  it("shows no-match hint when filters exclude all time series", async () => {
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump A",
        timeseries: [{ externalId: "ts-1", name: "Pressure", space: "cdf_cdm" }],
      },
    ];
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    await userEvent.type(screen.getByPlaceholderText("Search assets or time series…"), "missing");
    expect(screen.getByText("No time series match the current filters.")).toBeInTheDocument();
  });

  it("applies all-library filter and preselects matching tags", async () => {
    const listGlobalGroups = vi.fn(async () => [
      { id: "g1", name: "Group 1", tags: ["ts-1"] },
      { id: "g2", name: "Group 2", tags: ["ts-2"] },
    ]);
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump A",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
    ];

    renderWithProviders(
      <PopulateTimeSeriesModal
        {...defaultProps}
        listGlobalGroups={listGlobalGroups}
        listGlobalBundles={vi.fn(async () => [
          { id: "bundle-1", name: "Bundle A", ruleGroupIds: [] },
        ])}
      />
    );

    await waitFor(() => expect(listGlobalGroups).toHaveBeenCalled());
    await waitFor(() => expect(screen.getByRole("combobox")).not.toBeDisabled());
    await userEvent.selectOptions(screen.getByRole("combobox"), "all-library");
    await waitFor(() => expect(populateState.preSelectFromRules).toHaveBeenCalled());
    expect(screen.queryByText(/\d+ match$/)).not.toBeInTheDocument();
    expect(screen.getByText("Pressure")).toBeInTheDocument();
    expect(screen.getByText("Flow")).toBeInTheDocument();
  });

  it("filters by specific bundle and marks already-added time series", async () => {
    const listGlobalBundles = vi.fn(async () => [
      { id: "bundle-1", name: "Bundle A", ruleGroupIds: ["g1"] },
    ]);
    const listGlobalGroups = vi.fn(async () => [
      { id: "g1", name: "Group 1", tags: ["ts-1", "ts-2"] },
    ]);
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump A",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm", description: "Main" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
    ];
    populateState.isOnCanvas.mockImplementation((ts) => ts.externalId === "ts-2");

    renderWithProviders(
      <PopulateTimeSeriesModal
        {...defaultProps}
        existingTsExternalIds={new Set(["ts-2"])}
        canvasTsTags={new Set(["Flow"])}
        listGlobalBundles={listGlobalBundles}
        listGlobalGroups={listGlobalGroups}
      />
    );

    await waitFor(() => expect(listGlobalBundles).toHaveBeenCalled());
    await waitFor(() =>
      expect(screen.getByRole("option", { name: "Bundle A" })).toBeInTheDocument()
    );
    await userEvent.selectOptions(screen.getByRole("combobox"), "bundle-1");
    expect(screen.getByText("Already on blueprint")).toBeInTheDocument();
    expect(screen.getByText("Main")).toBeInTheDocument();
  });

  it("selects and deselects all selectable time series for an asset", async () => {
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
    ];

    const { unmount } = renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    await userEvent.click(screen.getByRole("button", { name: "Expand asset" }));
    await userEvent.click(screen.getByRole("button", { name: "Select all time series on Pump" }));
    expect(populateState.selectAllForAsset).toHaveBeenCalledWith("shape-1", [
      expect.objectContaining({ externalId: "ts-1" }),
      expect.objectContaining({ externalId: "ts-2" }),
    ]);

    unmount();
    populateState.isSelected.mockReturnValue(true);
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    await userEvent.click(screen.getByRole("button", { name: "Expand asset" }));
    await userEvent.click(screen.getByRole("button", { name: "Deselect all time series on Pump" }));
    expect(populateState.deselectAllForAsset).toHaveBeenCalled();
  });

  it("calls selectAllLinked with assets array from linked section button, and deselectAllLinked when all are selected", async () => {
    const assets = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
    ];
    populateState.assetsWithTs = assets;

    const { unmount } = renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    await userEvent.click(screen.getByRole("button", { name: "Select all linked time series" }));
    expect(populateState.selectAllLinked).toHaveBeenCalledWith(assets);

    unmount();
    populateState.isSelected.mockReturnValue(true);
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    await userEvent.click(screen.getByRole("button", { name: "Deselect all linked time series" }));
    expect(populateState.deselectAllLinked).toHaveBeenCalledWith(assets);
  });

  it("reads 'Select N shown' and passes only matching assets to selectAllLinked when searching", async () => {
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump A",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
      {
        shapeId: "shape-2",
        assetExternalId: "asset-2",
        assetSpace: "cdf_cdm",
        assetName: "Valve",
        timeseries: [{ externalId: "ts-3", name: "Position", space: "cdf_cdm" }],
      },
    ];

    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    const searchInput = screen.getByPlaceholderText(/^Search assets or/);
    await userEvent.type(searchInput, "flow");

    const selectButton = screen.getByRole("button", {
      name: "Select 1 shown linked time series",
    });
    expect(selectButton).toHaveTextContent("Select 1 shown");

    await userEvent.click(selectButton);
    expect(populateState.selectAllLinked).toHaveBeenCalledWith([
      expect.objectContaining({
        shapeId: "shape-1",
        timeseries: [expect.objectContaining({ externalId: "ts-2", name: "Flow" })],
      }),
    ]);
  });

  it("disables the linked section button when isOnCanvas returns true for all linked time series", () => {
    populateState.assetsWithTs = [
      {
        shapeId: "shape-1",
        assetExternalId: "asset-1",
        assetSpace: "cdf_cdm",
        assetName: "Pump",
        timeseries: [
          { externalId: "ts-1", name: "Pressure", space: "cdf_cdm" },
          { externalId: "ts-2", name: "Flow", space: "cdf_cdm" },
        ],
      },
    ];
    populateState.isOnCanvas.mockReturnValue(true);

    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    const linkedButton = screen.getByRole("button", {
      name: "Select all linked time series",
    });
    expect(linkedButton).toBeDisabled();
  });

  it("renders unlinked button with name 'Select all unlinked time series' and calls selectAllUnlinked", async () => {
    populateState.unlinkedTimeseries = [
      { externalId: "ts-u1", name: "Unlinked TS 1", space: "cdf_cdm" },
      { externalId: "ts-u2", name: "Unlinked TS 2", space: "cdf_cdm" },
    ];

    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
    const unlinkedButton = screen.getByRole("button", {
      name: "Select all unlinked time series",
    });
    expect(unlinkedButton).toBeInTheDocument();

    await userEvent.click(unlinkedButton);
    expect(populateState.selectAllUnlinked).toHaveBeenCalledWith([
      expect.objectContaining({ externalId: "ts-u1" }),
      expect.objectContaining({ externalId: "ts-u2" }),
    ]);
  });

  describe("summary counts", () => {
    const ts = (externalId: string, name: string) => ({ externalId, name, space: "cdf_cdm" });
    const asset = (n: number, timeseries: ReturnType<typeof ts>[]) => ({
      shapeId: `shape-${n}`,
      assetExternalId: `asset-${n}`,
      assetSpace: "cdf_cdm",
      assetName: `Pump ${n}`,
      timeseries,
    });

    it("shows plain counts when nothing is filtered", () => {
      populateState.assetsWithTs = [
        asset(1, [ts("ts-1", "Pressure"), ts("ts-2", "Flow")]),
        asset(2, [ts("ts-3", "Temp")]),
      ];
      populateState.unlinkedTimeseries = [ts("u-1", "Orphan A"), ts("u-2", "Orphan B")];
      renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
      expect(screen.getByText("3 time series on 2 assets")).toBeInTheDocument();
      expect(screen.getByText("2 time series")).toBeInTheDocument();
    });

    it("uses singular forms for one time series on one asset", () => {
      populateState.assetsWithTs = [asset(1, [ts("ts-1", "Pressure")])];
      populateState.unlinkedTimeseries = [ts("u-1", "Orphan A")];
      renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
      expect(screen.getByText("1 time series on 1 asset")).toBeInTheDocument();
      expect(screen.getByText("1 time series")).toBeInTheDocument();
    });

    it("shows Showing X of Y when a search narrows the list", async () => {
      populateState.assetsWithTs = [
        asset(1, [ts("ts-1", "Pressure"), ts("ts-2", "Flow")]),
        asset(2, [ts("ts-3", "Temp")]),
      ];
      populateState.unlinkedTimeseries = [ts("u-1", "Orphan flow"), ts("u-2", "Orphan B")];
      renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} />);
      await userEvent.type(screen.getByPlaceholderText("Search assets or time series…"), "flow");
      expect(screen.getByText("Showing 1 of 3 time series on 1 of 2 assets")).toBeInTheDocument();
      expect(screen.getByText("Showing 1 of 2 time series")).toBeInTheDocument();
    });

    it("counts a bundle filter against this blueprint only", async () => {
      populateState.assetsWithTs = [
        asset(1, [ts("ts-1", "Pressure"), ts("ts-2", "Flow")]),
        asset(2, [ts("ts-3", "Temp")]),
      ];
      renderWithProviders(
        <PopulateTimeSeriesModal
          {...defaultProps}
          listGlobalGroups={vi.fn(async () => [
            // Tags outnumber time series on this blueprint, as in the real library.
            { id: "g1", name: "Group 1", tags: ["ts-1", "ts-other-1", "ts-other-2", "ts-other-3"] },
          ])}
          listGlobalBundles={vi.fn(async () => [
            { id: "bundle-1", name: "Bundle A", ruleGroupIds: ["g1"] },
          ])}
        />
      );
      await waitFor(() =>
        expect(screen.getByRole("option", { name: "Bundle A" })).toBeInTheDocument()
      );
      await userEvent.selectOptions(screen.getByRole("combobox"), "bundle-1");
      expect(screen.getByText("Showing 1 of 3 time series on 1 of 2 assets")).toBeInTheDocument();
      expect(screen.queryByText(/\bmatch\b/)).not.toBeInTheDocument();
    });
  });

  it("calls onClose from cancel button", async () => {
    const onClose = vi.fn();
    renderWithProviders(<PopulateTimeSeriesModal {...defaultProps} onClose={onClose} />);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onClose).toHaveBeenCalled();
  });
});
