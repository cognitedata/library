import { getAppSettingsFromNode, resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition, PropertyBinding } from "@/Blueprint/typings";
import { CARD_SECTION_KEYS } from "@/Blueprint/utils/card-field-groups";
import {
  buildViewCardFieldStorageKey,
  readStoredCardFieldChoices,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { AssetCard } from "./AssetCard";

const assetQuery = { data: undefined as Record<string, unknown> | undefined, isLoading: false };
const timeSeriesQuery = { data: [] as Array<Record<string, unknown>>, isLoading: false };
const latestQuery = {
  data: new Map<string, { value: number | string; timestamp: number }>(),
};
const sparklineQuery = { data: [], isLoading: false, error: null as Error | null };
const viewPropsQuery = { data: [{ identifier: "description", category: "scalar" }] };

const assetFieldStorageKey = buildViewCardFieldStorageKey(
  "asset-card-fields",
  resolvedAppView(getAppSettingsFromNode(), "Asset")
);

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));

// Consumed via direct hook import; stubbed so the test controls relation view properties.
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => viewPropsQuery,
}));

// Consumed via direct hook import; stubbed to control asset query data and loading states.
vi.mock("@/Blueprint/hooks/useQuery/useAssetCardQuery", () => ({
  useAssetDetailsQuery: () => assetQuery,
  useAssetTimeSeriesQuery: () => timeSeriesQuery,
  useAssetSparklineQuery: () => sparklineQuery,
}));

// Chart component renders canvas/SVG; a light stub keeps this unit test in happy-dom.
vi.mock("@/Blueprint/hooks/useQuery/timeSeriesLatestCache", () => ({
  // Readings keyed by space and externalId; these tests key their fixtures by externalId.
  useTimeSeriesLatestReadings: () => {
    const byExternalId = (key: string) => key.split("\u0000")[1] ?? key;
    const data = latestQuery.data as Map<string, unknown> | undefined;
    return {
      readings: {
        get: (key: string) => data?.get(byExternalId(key)),
        has: (key: string) => Boolean(data?.has(byExternalId(key))),
        size: data?.size ?? 0,
      },
      status: "success",
      dataUpdatedAt: 0,
    };
  },
}));
vi.mock("@/Blueprint/utils/sparkline-chart", () => ({
  SparklineChart: () => <div data-testid="asset-sparkline" />,
}));

describe("AssetCard", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    assetQuery.data = undefined;
    assetQuery.isLoading = false;
    timeSeriesQuery.data = [];
    timeSeriesQuery.isLoading = false;
    sparklineQuery.error = null;
    viewPropsQuery.data = [{ identifier: "description", category: "scalar" }];
    localStorage.clear();
  });

  it("shows loading state while asset details load", () => {
    assetQuery.isLoading = true;
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Loading details...")).toBeInTheDocument();
  });

  it("shows asset name from props when query has no data", () => {
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Pump 101")).toBeInTheDocument();
  });

  it("shows a drag grip in the header", () => {
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
        onPositionChange={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByTestId("card-drag-grip")).toBeInTheDocument();
  });

  it("shows empty linked timeseries state", () => {
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("No linked time series")).toBeInTheDocument();
  });

  it("renders linked timeseries rows and add button", async () => {
    const onAdd = vi.fn();
    timeSeriesQuery.data = [
      {
        externalId: "ts-1",
        name: "Pressure",
        space: "cdf_cdm",
        isString: false,
      },
    ];
    latestQuery.data = new Map([["ts-1", { value: 12, timestamp: Date.now() }]]);

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        parentShapeId="shape-1"
        onAddTimeSeriesToCanvas={onAdd}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Pressure")).toBeInTheDocument();
    await userEvent.click(screen.getByLabelText("Add time series to blueprint"));
    expect(onAdd).toHaveBeenCalledWith(expect.objectContaining({ externalId: "ts-1" }));
  });

  it("calls onClose when close button is clicked", async () => {
    const onClose = vi.fn();
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={onClose}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.click(screen.getByLabelText("Close asset card"));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("renders metadata rows when asset details are loaded", () => {
    assetQuery.data = {
      externalId: "asset-1",
      name: "Pump 101",
      description: "Main process pump",
    };

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Main process pump")).toBeInTheDocument();
  });

  it("makes the card's text selectable and copyable without dragging the card", () => {
    assetQuery.data = { externalId: "asset-1", name: "Pump 101", description: "Main process pump" };
    const onPositionChange = vi.fn();
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onPositionChange={onPositionChange}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    const title = screen.getByText("Pump 101");
    const card = title.closest("[data-native-select]") as HTMLElement;
    expect(card).toHaveAttribute("tabindex", "-1");
    expect(getComputedStyle(card).userSelect).toBe("text");
    expect(getComputedStyle(title).userSelect).toBe("text");
    expect(getComputedStyle(title.parentElement!.parentElement!).userSelect).toBe("none");

    fireEvent.pointerDown(title, { button: 0, clientX: 50, clientY: 50, pointerId: 1 });
    fireEvent.pointerMove(title, { clientX: 150, clientY: 150, pointerId: 1 });
    fireEvent.pointerUp(title, { pointerId: 1 });
    expect(onPositionChange).not.toHaveBeenCalled();

    fireEvent.pointerDown(screen.getByText("Main process pump"), { button: 0 });
    expect(card).toHaveFocus();
  });

  it("shows loading state for linked time series", () => {
    timeSeriesQuery.isLoading = true;
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Loading time series...")).toBeInTheDocument();
  });

  it("shows already-on-canvas state for linked time series", () => {
    timeSeriesQuery.data = [
      { externalId: "ts-1", name: "Pressure", space: "cdf_cdm", isString: false },
    ];
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        parentShapeId="shape-1"
        addedTimeSeriesIds={new Set(["ts-1"])}
        onAddTimeSeriesToCanvas={vi.fn()}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByRole("button", { name: "Add time series to blueprint" })).toBeDisabled();
  });

  it("opens a picker grouped into properties, sections and rule details", async () => {
    assetQuery.data = { externalId: "asset-1", name: "Pump 101", description: "Desc" };

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.click(screen.getByLabelText("Customize"));

    expect(screen.getByText("Card fields")).toBeInTheDocument();
    expect(screen.getByText(/^Asset card · /)).toBeInTheDocument();
    expect(screen.getByText(/Just for you, on every asset card in this view/)).toBeInTheDocument();
    const properties = screen.getByRole("group", { name: "Properties" });
    expect(within(properties).getByRole("checkbox", { name: "Description" })).toBeChecked();

    await userEvent.click(screen.getByRole("tab", { name: "Sections" }));
    const sections = screen.getByRole("group", { name: "Sections" });
    expect(
      within(sections)
        .getAllByRole("checkbox")
        .map((box) => [box.closest("label")?.textContent, (box as HTMLInputElement).checked])
    ).toEqual([
      ["Applied rules", true],
      ["Linked time series", true],
    ]);

    await userEvent.click(screen.getByRole("tab", { name: "Rules" }));
    const ruleDetails = screen.getByRole("group", { name: "Rules" });
    expect(
      within(ruleDetails)
        .getAllByRole("checkbox")
        .map((box) => [box.closest("label")?.textContent, (box as HTMLInputElement).checked])
    ).toEqual([
      ["Basis", true],
      ["Component", false],
      ["Description", false],
      ["Reference", true],
      ["Units", false],
    ]);
  });

  it("hides the linked time series section when it is turned off", async () => {
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Linked time series")).toBeInTheDocument();

    await userEvent.click(screen.getByLabelText("Customize"));
    await userEvent.click(screen.getByRole("tab", { name: "Sections" }));
    await userEvent.click(screen.getByRole("checkbox", { name: "Linked time series" }));

    expect(screen.queryByText("No linked time series")).not.toBeInTheDocument();
    expect(readStoredCardFieldChoices(assetFieldStorageKey)).toEqual({
      [CARD_SECTION_KEYS.linkedTimeSeries]: false,
    });
  });

  it("hides a property when it is turned off in the picker", async () => {
    assetQuery.data = { externalId: "asset-1", name: "Pump 101", description: "Main process pump" };

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Main process pump")).toBeInTheDocument();

    await userEvent.click(screen.getByLabelText("Customize"));
    await userEvent.click(
      within(screen.getByRole("group", { name: "Properties" })).getByRole("checkbox", {
        name: "Description",
      })
    );

    expect(screen.queryByText("Main process pump")).not.toBeInTheDocument();
  });

  it("lists direct relation properties, but not reverse relations", async () => {
    assetQuery.data = {
      externalId: "asset-1",
      name: "Pump 101",
      parent: { space: "sp", externalId: "plant-root" },
    };
    viewPropsQuery.data = [
      { identifier: "description", category: "scalar" },
      { identifier: "parent", category: "direct_relation" },
      { identifier: "children", category: "reverse_direct" },
    ];
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("plant-root")).toBeInTheDocument();

    await userEvent.click(screen.getByLabelText("Customize"));
    const properties = within(screen.getByRole("group", { name: "Properties" }));
    expect(properties.getByRole("checkbox", { name: "Parent" })).toBeChecked();
    expect(properties.queryByRole("checkbox", { name: "Children" })).not.toBeInTheDocument();
  });

  it("lets a rule's field be hidden like any other", async () => {
    assetQuery.data = { externalId: "asset-1", name: "Pump 101", materialGroup: "Carbon steel" };
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
        ruleContextFieldKeys={["materialGroup"]}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Carbon steel")).toBeInTheDocument();

    await userEvent.click(screen.getByLabelText("Customize"));
    await userEvent.click(screen.getByRole("checkbox", { name: "Material Group" }));

    expect(screen.queryByText("Carbon steel")).not.toBeInTheDocument();
    expect(readStoredCardFieldChoices(assetFieldStorageKey)).toEqual({ materialGroup: false });
  });

  it("shows sparkline error state for linked numeric time series", () => {
    timeSeriesQuery.data = [
      { externalId: "ts-1", name: "Pressure", space: "cdf_cdm", isString: false },
    ];
    sparklineQuery.error = new Error("trend failed");
    latestQuery.data = new Map([["ts-1", { value: 12, timestamp: Date.now() }]]);

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Unable to load trend data")).toBeInTheDocument();
  });

  it("shows empty sparkline message when no datapoints are returned", () => {
    timeSeriesQuery.data = [
      { externalId: "ts-1", name: "Pressure", space: "cdf_cdm", isString: false },
    ];
    sparklineQuery.data = [];

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("No datapoints in the last 6 months")).toBeInTheDocument();
  });

  it("renders string time series latest value and description", () => {
    timeSeriesQuery.data = [
      {
        externalId: "ts-status",
        name: "Status",
        space: "cdf_cdm",
        type: "string",
        isString: true,
        description: "Operating mode",
      },
    ];
    latestQuery.data = new Map([["ts-status", { value: "RUNNING", timestamp: Date.now() }]]);

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Operating mode")).toBeInTheDocument();
    expect(screen.getByText("RUNNING")).toBeInTheDocument();
  });

  it("renders headerActions in the card header", () => {
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
        headerActions={<button type="button">Custom action</button>}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByRole("button", { name: "Custom action" })).toBeInTheDocument();
  });

  it("renders applied rules when fired asset-context groups are present", () => {
    const blueprint = {
      ruleGroups: [
        {
          id: "rg-relation",
          name: "Likelihood of Failure A",
          enabled: true,
          displayOrder: 0,
          rules: [{ propertyBinding: [{ extractor: "METADATA", view: "WorkOrder" }] }],
        },
      ],
      shapeRuleGroups: { "shape-1": ["rg-relation"] },
    } as unknown as BlueprintDefinition;

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="NHF-PI0012A"
        position={{ x: 10, y: 20 }}
        parentShapeId="shape-1"
        blueprint={blueprint}
        ruleOutputs={[
          {
            id: "rg-relation",
            expression: "activities_any == true",
            fill: "#ef4444",
          },
        ]}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Applied rules")).toBeInTheDocument();
    expect(screen.getByText("Likelihood of Failure A")).toBeInTheDocument();
  });

  it("renders empty placeholder when visible field has no value on the asset", () => {
    assetQuery.data = { externalId: "asset-1", name: "Pump 101" };
    localStorage.setItem(assetFieldStorageKey, JSON.stringify(["description", "manufacturer"]));
    viewPropsQuery.data = [
      { identifier: "description", category: "scalar" },
      { identifier: "manufacturer", category: "scalar" },
    ];

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Description")).toBeInTheDocument();
    expect(screen.getByText("Manufacturer")).toBeInTheDocument();
    const dashes = screen.getAllByText("—");
    expect(dashes.length).toBeGreaterThanOrEqual(2);
  });

  it("shows the value a rule read for a field the Asset view does not hold", () => {
    assetQuery.data = { externalId: "asset-1", name: "Pump 101" };
    localStorage.setItem(assetFieldStorageKey, JSON.stringify(["corrosionRate"]));
    viewPropsQuery.data = [{ identifier: "description", category: "scalar" }];

    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
        ruleContextFieldKeys={["corrosionRate"]}
        ruleFieldValues={{ corrosionRate: 5 }}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("5")).toBeInTheDocument();
  });

  it("shows the empty placeholder under applied rules when no asset-context group fired", () => {
    renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="NHF-PI0012A"
        position={{ x: 10, y: 20 }}
        parentShapeId="shape-1"
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const appliedRules = screen.getByText("Applied rules").parentElement!;
    expect(within(appliedRules).getByText("—")).toBeInTheDocument();
  });

  describe("applied rule details", () => {
    const relationBinding: PropertyBinding = {
      space: "sp",
      view: "WorkOrder",
      version: "v1",
      property: "status",
      extractor: "METADATA",
    };
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-relation",
          name: "Likelihood of Failure A",
          rules: [
            makeRule({
              id: "breach",
              expression: "activities_any == true",
              output: { fill: "#ef4444" },
              propertyBinding: [relationBinding],
              metadata: { basis: "Safety standard 4", documentReference: "Doc 7", units: "count" },
            }),
            makeRule({
              id: "within",
              expression: "activities_any == false",
              output: { fill: "#22c55e" },
              propertyBinding: [relationBinding],
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-1": ["rg-relation"] },
    });

    function renderWithAppliedRule() {
      return renderWithProviders(
        <AssetCard
          assetExternalId="asset-1"
          assetName="NHF-PI0012A"
          position={{ x: 10, y: 20 }}
          parentShapeId="shape-1"
          blueprint={blueprint}
          ruleOutputs={[
            { id: "rg-relation", expression: "activities_any == false", fill: "#22c55e" },
          ]}
          onClose={vi.fn()}
        />,
        { mockClient: createMockCogniteClient() }
      );
    }

    it("shows basis and reference for a non-alerting rule from its group's breach rule", () => {
      renderWithAppliedRule();

      expect(screen.getByText("Likelihood of Failure A")).toBeInTheDocument();
      expect(screen.getByText("Safety standard 4")).toBeInTheDocument();
      expect(screen.getByText("Doc 7")).toBeInTheDocument();
      expect(screen.queryByText("count")).not.toBeInTheDocument();
    });

    it("toggles rule details from the picker", async () => {
      renderWithAppliedRule();

      await userEvent.click(screen.getByLabelText("Customize"));
      await userEvent.click(screen.getByRole("tab", { name: "Rules" }));
      const ruleDetails = screen.getByRole("group", { name: "Rules" });
      await userEvent.click(within(ruleDetails).getByRole("checkbox", { name: "Basis" }));
      await userEvent.click(within(ruleDetails).getByRole("checkbox", { name: "Units" }));
      await userEvent.click(within(ruleDetails).getByRole("checkbox", { name: "Component" }));
      await userEvent.click(screen.getByTitle("Close"));

      expect(screen.queryByText("Basis")).not.toBeInTheDocument();
      expect(screen.queryByText("Safety standard 4")).not.toBeInTheDocument();
      expect(screen.getByText("count")).toBeInTheDocument();
      expect(screen.getByText("Component").nextElementSibling).toHaveTextContent("—");
    });

    it("hides the applied rules section when it is turned off", () => {
      writeStoredCardFieldChoices(assetFieldStorageKey, {
        [CARD_SECTION_KEYS.appliedRules]: false,
      });
      renderWithAppliedRule();

      expect(screen.queryByText("Applied rules")).not.toBeInTheDocument();
      expect(screen.queryByText("Likelihood of Failure A")).not.toBeInTheDocument();
    });

    it("keeps old saved properties and shows new fields at their defaults", () => {
      assetQuery.data = { externalId: "asset-1", name: "Pump 101", type: "Centrifugal" };
      viewPropsQuery.data = [
        { identifier: "description", category: "scalar" },
        { identifier: "type", category: "scalar" },
      ];
      localStorage.setItem(assetFieldStorageKey, JSON.stringify(["type"]));
      renderWithAppliedRule();

      expect(screen.getByText("Centrifugal")).toBeInTheDocument();
      expect(screen.queryByText("Description")).not.toBeInTheDocument();
      expect(screen.getByText("Linked time series")).toBeInTheDocument();
      expect(screen.getByText("Applied rules")).toBeInTheDocument();
      expect(screen.getByText("Basis")).toBeInTheDocument();
      expect(screen.getByText("Reference")).toBeInTheDocument();
      expect(screen.queryByText("Units")).not.toBeInTheDocument();
      expect(localStorage.getItem(assetFieldStorageKey)).toBe(JSON.stringify(["type"]));
      // The old list became choices: listed on, unlisted defaults off.
      expect(readStoredCardFieldChoices(assetFieldStorageKey)).toEqual({
        description: false,
        assetClass: false,
        tags: false,
        parent: false,
        type: true,
      });
    });
  });
});
