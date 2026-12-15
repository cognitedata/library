import { getAppSettingsFromNode, resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { PinnedTimeSeriesCard } from "@/Blueprint/state";
import type { PropertyBinding } from "@/Blueprint/typings";
import { CARD_SECTION_KEYS, RULE_DETAIL_KEYS } from "@/Blueprint/utils/card-field-groups";
import {
  buildViewCardFieldStorageKey,
  readStoredCardFieldChoices,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import {
  makeBlueprintDefinition,
  makeRule,
  makeRuleGroup,
  makeRuleOutput,
} from "@/test-utils/factories";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act, fireEvent, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type Konva from "konva";
import { createRef } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TimeSeriesCard } from "./TimeSeriesCard";

const detailQuery = { data: undefined as Record<string, unknown> | undefined, isLoading: false };
const latestQuery = {
  data: new Map<
    string,
    { value: number | string; timestamp: number; unit?: string; unitExternalId?: string }
  >(),
  isLoading: false,
};
const trendQuery = {
  data: [] as Array<{ timestamp: number; average: number }>,
  isLoading: false,
  error: null as Error | null,
};
const viewPropsQuery = {
  data: [{ identifier: "unit", category: "direct_relation", dmDisplayName: "Unit" }],
};

const unitCatalogState = vi.hoisted(() => ({ catalog: new Map<string, string>() }));

const tsFieldStorageKey = buildViewCardFieldStorageKey(
  "timeseries-card-fields",
  resolvedAppView(getAppSettingsFromNode(), "Time Series")
);

// Consumed via a direct hook import; stubbed to provide default app config without mounting AppConfigContext.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));

// Consumed via a direct hook import; stubbed so the catalog is deterministic without CDF.
vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => unitCatalogState.catalog,
}));

// Consumed via a direct hook import; stubbed to provide view property schema without network queries.
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => viewPropsQuery,
}));

// Consumed via direct hook imports; stubbed to supply deterministic time series queries without CDF.
vi.mock("@/Blueprint/hooks/useQuery/useAssetCardQuery", () => ({
  useTimeSeriesDetailQuery: () => detailQuery,
  useTimeSeriesTrendQuery: () => trendQuery,
  getTrendTimeDomain: () => [0, 1],
}));

// Chart component depends on SVG/DOM layout; a light stub isolates card metadata rendering.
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
      status: latestQuery.isLoading ? "pending" : "success",
      dataUpdatedAt: 0,
    };
  },
}));
vi.mock("@/Blueprint/utils/sparkline-chart", () => ({
  SparklineChart: () => <div data-testid="sparkline-chart" />,
}));

const baseCard: PinnedTimeSeriesCard = {
  id: "card-1",
  shapeId: "shape-ts-1",
  timeSeriesExternalId: "tag-pressure",
  timeSeriesSpace: "cdf_cdm",
  timeSeriesName: "Pressure",
  position: { x: 120, y: 80 },
};

describe("TimeSeriesCard", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    detailQuery.data = undefined;
    detailQuery.isLoading = false;
    latestQuery.data = new Map();
    unitCatalogState.catalog = new Map();
    latestQuery.isLoading = false;
    trendQuery.data = [];
    trendQuery.isLoading = false;
    trendQuery.error = null;
    viewPropsQuery.data = [
      { identifier: "unit", category: "direct_relation", dmDisplayName: "Unit" },
    ];
    localStorage.clear();
  });

  it("shows loading state for metadata while detail query loads", () => {
    detailQuery.isLoading = true;
    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Loading…")).toBeInTheDocument();
  });

  it("shows card title from card name when instance is missing", () => {
    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Pressure")).toBeInTheDocument();
  });

  it("shows current reading for numeric timeseries", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      unit: "psi",
      isString: false,
    };
    latestQuery.data = new Map([["tag-pressure", { value: 42.5, timestamp: Date.now() }]]);

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Current reading")).toBeInTheDocument();
    expect(screen.getByText(/42\.5/)).toBeInTheDocument();
  });

  it("shows trend error message when sparkline query fails", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    trendQuery.error = new Error("fail");

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Unable to load trend data")).toBeInTheDocument();
  });

  it("calls onClose when close button is clicked", async () => {
    const onClose = vi.fn();
    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={onClose} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByLabelText("Close time series card"));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("changes trend period when period button is clicked", async () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    trendQuery.data = [{ timestamp: Date.now(), average: 10 }];

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "1 month" }));
    expect(screen.getByTestId("sparkline-chart")).toBeInTheDocument();
  });

  it("shows string timeseries latest value section", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Status",
      type: "string",
      isString: true,
    };
    latestQuery.data = new Map([["tag-pressure", { value: "OPEN", timestamp: Date.now() }]]);

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("Latest value")).toBeInTheDocument();
    expect(screen.getByText("OPEN")).toBeInTheDocument();
  });

  it("shows description when instance has description", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      description: "Discharge pressure sensor",
      isString: false,
    };

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("Discharge pressure sensor")).toBeInTheDocument();
  });

  it("shows trend loading spinner while sparkline loads", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    trendQuery.isLoading = true;

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("Trend")).toBeInTheDocument();
  });

  it("opens a picker with the time series card's sections", async () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      unit: "psi",
      isString: false,
    };

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByLabelText("Customize"));

    expect(screen.getByText("Card fields")).toBeInTheDocument();
    expect(screen.getByText(/^Time series card · /)).toBeInTheDocument();
    expect(
      screen.getByText(/Just for you, on every time series card in this view/)
    ).toBeInTheDocument();
    expect(
      within(screen.getByRole("group", { name: "Properties" })).getByRole("checkbox", {
        name: "Unit",
      })
    ).toBeChecked();

    await userEvent.click(screen.getByRole("tab", { name: "Sections" }));
    const sections = screen.getByRole("group", { name: "Sections" });
    expect(within(sections).getByRole("checkbox", { name: "Latest value" })).toBeChecked();
    expect(within(sections).getByRole("checkbox", { name: "Trend" })).toBeChecked();
    expect(within(sections).getByRole("checkbox", { name: "Applied rules" })).toBeChecked();
    expect(within(sections).getAllByRole("checkbox")).toHaveLength(3);
  });

  it("hides the trend and latest value sections when they are turned off", async () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    latestQuery.data = new Map([["tag-pressure", { value: 42.5, timestamp: Date.now() }]]);

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByLabelText("Customize"));
    await userEvent.click(screen.getByRole("tab", { name: "Sections" }));
    await userEvent.click(screen.getByRole("checkbox", { name: "Trend" }));
    await userEvent.click(screen.getByRole("checkbox", { name: "Latest value" }));

    expect(screen.queryByRole("button", { name: "1 month" })).not.toBeInTheDocument();
    expect(screen.queryByText("Current reading")).not.toBeInTheDocument();
    expect(screen.queryByText(/42\.5/)).not.toBeInTheDocument();
    expect(readStoredCardFieldChoices(tsFieldStorageKey)).toEqual({
      [CARD_SECTION_KEYS.trend]: false,
      [CARD_SECTION_KEYS.latestValue]: false,
    });
  });

  it("shows the empty placeholder for a numeric time series without a latest value", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("Current reading").nextElementSibling).toHaveTextContent("—");
  });

  it("shows the empty placeholder for a string time series without a latest value", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Status", isString: true };

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("Latest value").nextElementSibling).toHaveTextContent("—");
    expect(screen.queryByText("Trend")).not.toBeInTheDocument();
  });

  it("shows the description block for old saved properties that omit description", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      description: "Discharge pressure sensor",
      isString: false,
    };
    localStorage.setItem(tsFieldStorageKey, JSON.stringify(["unit"]));

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("Discharge pressure sensor")).toBeInTheDocument();
  });

  it("shows Description as checked for old saved properties, and one click hides it", async () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      description: "Discharge pressure sensor",
      isString: false,
    };
    localStorage.setItem(tsFieldStorageKey, JSON.stringify(["unit"]));

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByLabelText("Customize"));
    const propertyToggle = () =>
      within(screen.getByRole("group", { name: "Properties" })).getByRole("checkbox", {
        name: "Description",
      });
    expect(propertyToggle()).toBeChecked();
    await userEvent.click(propertyToggle());

    expect(screen.queryByText("Discharge pressure sensor")).not.toBeInTheDocument();
    expect(propertyToggle()).not.toBeChecked();
  });

  it("hides the description block when description was explicitly turned off in choices", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      description: "Discharge pressure sensor",
      isString: false,
    };
    localStorage.setItem(tsFieldStorageKey, JSON.stringify(["unit"]));
    writeStoredCardFieldChoices(tsFieldStorageKey, { description: false });

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.queryByText("Discharge pressure sensor")).not.toBeInTheDocument();
    expect(screen.queryByText("Description")).not.toBeInTheDocument();
  });

  it("hides the description without wiping section choices saved for an older view version", async () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      description: "Discharge pressure sensor",
      isString: false,
    };
    writeStoredCardFieldChoices(`${tsFieldStorageKey}@v1`, { [CARD_SECTION_KEYS.trend]: false });

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.queryByText("Trend")).not.toBeInTheDocument();

    await userEvent.click(screen.getByLabelText("Customize"));
    await userEvent.click(
      within(screen.getByRole("group", { name: "Properties" })).getByRole("checkbox", {
        name: "Description",
      })
    );

    expect(screen.queryByText("Discharge pressure sensor")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "1 month" })).not.toBeInTheDocument();
    expect(readStoredCardFieldChoices(tsFieldStorageKey)).toEqual({
      [CARD_SECTION_KEYS.trend]: false,
      description: false,
    });
  });

  it("lists the unit, a direct relation, however the view properties were loaded", async () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByLabelText("Customize"));
    const unit = within(screen.getByRole("group", { name: "Properties" })).getByRole("checkbox", {
      name: "Unit",
    });
    expect(unit).toBeChecked();
    // The row and the picker option.
    expect(screen.getAllByText("Unit")).toHaveLength(2);
    await userEvent.click(unit);
    expect(screen.getAllByText("Unit")).toHaveLength(1);
  });

  it("omits Trend from the visible fields picker for string time series", async () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Status",
      isString: true,
    };

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByLabelText("Customize"));
    await userEvent.click(screen.getByRole("tab", { name: "Sections" }));

    const sections = screen.getByRole("group", { name: "Sections" });
    expect(within(sections).queryByRole("checkbox", { name: "Trend" })).not.toBeInTheDocument();
    expect(within(sections).getAllByRole("checkbox")).toHaveLength(2);
  });

  it("keeps old saved properties and shows new fields at their defaults", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      unit: "psi",
      type: "numeric",
    };
    localStorage.setItem(tsFieldStorageKey, JSON.stringify(["unit"]));

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("psi")).toBeInTheDocument();
    expect(screen.queryByText("numeric")).not.toBeInTheDocument();
    expect(screen.getByText("Current reading")).toBeInTheDocument();
    expect(screen.getByText("Trend")).toBeInTheDocument();
    expect(screen.getByText("Applied rules")).toBeInTheDocument();
    expect(localStorage.getItem(tsFieldStorageKey)).toBe(JSON.stringify(["unit"]));
  });

  describe("applied rule details", () => {
    const currentValueBinding: PropertyBinding = {
      space: "cdf_cdm",
      view: "CogniteTimeSeries",
      version: "v1",
      property: "latest_value",
      extractor: "CURRENT_VALUE",
    };
    const blueprint = makeBlueprintDefinition({
      shapeRuleGroups: { "shape-ts-1": ["rg-limit"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-limit",
          name: "Discharge pressure limit",
          tags: ["tag-pressure"],
          rules: [
            makeRule({
              id: "breach",
              expression: "latest_value > 4.8",
              propertyBinding: [currentValueBinding],
              output: makeRuleOutput({ fill: "#ef4444" }),
              metadata: { basis: "Limit 12", documentReference: "Section 4.2", units: "bar" },
            }),
            makeRule({
              id: "within",
              expression: "latest_value <= 4.8",
              propertyBinding: [currentValueBinding],
              output: makeRuleOutput({ fill: "#22c55e" }),
            }),
          ],
        }),
      ],
    });

    const renderWithWithinRangeRule = () =>
      renderWithProviders(
        <TimeSeriesCard
          card={baseCard}
          blueprint={blueprint}
          ruleOutputs={[{ id: "rg-limit", expression: "latest_value <= 4.8", fill: "#22c55e" }]}
          onClose={vi.fn()}
        />,
        { mockClient: createMockCogniteClient() }
      );

    it("shows basis and reference for a non-alerting rule from its group's breach rule", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      renderWithWithinRangeRule();

      expect(screen.getByText("Discharge pressure limit")).toBeInTheDocument();
      expect(screen.getByText("Limit 12")).toBeInTheDocument();
      expect(screen.getByText("Section 4.2")).toBeInTheDocument();
      expect(screen.queryByText("bar")).not.toBeInTheDocument();
    });

    it("follows the stored rule detail choices", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      writeStoredCardFieldChoices(tsFieldStorageKey, {
        [RULE_DETAIL_KEYS.basis]: false,
        [RULE_DETAIL_KEYS.units]: true,
        [RULE_DETAIL_KEYS.description]: true,
      });
      renderWithWithinRangeRule();

      expect(screen.queryByText("Limit 12")).not.toBeInTheDocument();
      expect(screen.getByText("bar")).toBeInTheDocument();
      expect(screen.getByText("Description").nextElementSibling).toHaveTextContent("—");
    });

    it("hides the applied rules section when it is turned off", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      writeStoredCardFieldChoices(tsFieldStorageKey, {
        [CARD_SECTION_KEYS.appliedRules]: false,
      });
      renderWithWithinRangeRule();

      expect(screen.queryByText("Applied rules")).not.toBeInTheDocument();
      expect(screen.queryByText("Discharge pressure limit")).not.toBeInTheDocument();
    });
  });

  it("shows period-specific empty copy when trend has no datapoints", async () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    trendQuery.data = [];

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "1 month" }));
    expect(screen.getByText("No datapoints in the last month")).toBeInTheDocument();
  });

  it("renders connector line when linkAnchor is provided", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    const cardWithAnchor = {
      ...baseCard,
      linkAnchor: { x: 600, y: 300 },
      position: { x: 120, y: 80 },
    };

    const { container } = renderWithProviders(
      <TimeSeriesCard card={cardWithAnchor} onClose={vi.fn()} />,
      { mockClient: createMockCogniteClient() }
    );

    expect(container.querySelector("svg line")).toBeInTheDocument();
  });

  it("shows string latest value loading state", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Status",
      type: "string",
      isString: true,
    };
    latestQuery.isLoading = true;

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getAllByText("Loading…").length).toBeGreaterThan(0);
  });

  it("renders headerActions in the card header", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };

    renderWithProviders(
      <TimeSeriesCard
        card={baseCard}
        onClose={vi.fn()}
        headerActions={<button type="button">Pin action</button>}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByRole("button", { name: "Pin action" })).toBeInTheDocument();
  });

  it("calls onPositionChange when header is dragged", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    const onPositionChange = vi.fn();
    renderWithProviders(
      <TimeSeriesCard card={baseCard} onClose={vi.fn()} onPositionChange={onPositionChange} />,
      { mockClient: createMockCogniteClient() }
    );
    const header = screen.getByText("Pressure").closest("div")!.parentElement!;
    fireEvent.pointerDown(header, { button: 0, clientX: 200, clientY: 200, pointerId: 2 });
    fireEvent.pointerMove(header, { clientX: 240, clientY: 230, pointerId: 2 });
    fireEvent.pointerUp(header, { pointerId: 2 });
    expect(onPositionChange).toHaveBeenCalledWith(
      expect.objectContaining({ x: expect.any(Number), y: expect.any(Number) })
    );
  });

  describe("copying text", () => {
    const renderCard = (onPositionChange = vi.fn()) => {
      detailQuery.data = {
        externalId: "tag-pressure",
        name: "Pressure",
        description: "DR-724 TOP INTERFACE",
        isString: false,
      };
      renderWithProviders(
        <TimeSeriesCard card={baseCard} onClose={vi.fn()} onPositionChange={onPositionChange} />,
        { mockClient: createMockCogniteClient() }
      );
      return { onPositionChange, wrapper: screen.getByTestId("timeseries-card-wrapper") };
    };

    it("marks the card so blueprint shortcuts leave its text to the browser", () => {
      const { wrapper } = renderCard();
      expect(wrapper).toHaveAttribute("data-native-select");
      expect(wrapper).toHaveAttribute("tabindex", "-1");
    });

    it("focuses the card when its content is pressed, but not a button", () => {
      const { wrapper } = renderCard();
      fireEvent.pointerDown(screen.getByText("DR-724 TOP INTERFACE"), { button: 0 });
      expect(wrapper).toHaveFocus();

      wrapper.blur();
      fireEvent.pointerDown(screen.getByLabelText("Customize"), { button: 0 });
      expect(wrapper).not.toHaveFocus();
    });

    it("does not drag the card when text is pressed in the title or the content", () => {
      const { onPositionChange, wrapper } = renderCard();
      const title = screen.getByText("Pressure");
      fireEvent.pointerDown(title, { button: 0, clientX: 200, clientY: 200, pointerId: 3 });
      fireEvent.pointerMove(title, { clientX: 260, clientY: 240, pointerId: 3 });
      fireEvent.pointerUp(title, { pointerId: 3 });
      const description = screen.getByText("DR-724 TOP INTERFACE");
      fireEvent.pointerDown(description, { button: 0, clientX: 200, clientY: 300, pointerId: 4 });
      fireEvent.pointerMove(description, { clientX: 260, clientY: 340, pointerId: 4 });
      fireEvent.pointerUp(description, { pointerId: 4 });
      expect(onPositionChange).not.toHaveBeenCalled();
      expect(wrapper).toBeInTheDocument();
    });

    it("makes the text selectable but keeps the header's empty area a drag handle", () => {
      const { wrapper } = renderCard();
      expect(getComputedStyle(wrapper).userSelect).toBe("text");
      expect(getComputedStyle(screen.getByText("Pressure")).userSelect).toBe("text");
      const header = screen.getByText("Pressure").closest("div")!.parentElement!;
      expect(getComputedStyle(header).userSelect).toBe("none");
      expect(getComputedStyle(header).cursor).toBe("grab");
    });
  });

  it("colours the reading by the rule evaluation's result for this shape", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    latestQuery.data = new Map([["tag-pressure", { value: 5.48, timestamp: Date.now() }]]);
    const blueprint = makeBlueprintDefinition({
      shapeRuleGroups: { "shape-ts-1": ["rg-1"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-1",
          tags: ["tag-pressure"],
          rules: [
            makeRule({
              id: "rule-1",
              name: "High pressure",
              expression: "latest_value > 4.8",
              propertyBinding: [{ extractor: "CURRENT_VALUE", property: "latest_value" } as never],
              output: makeRuleOutput({ fill: "#22c55e" }),
            }),
          ],
        }),
      ],
    });

    const { rerender } = renderWithProviders(
      <TimeSeriesCard card={baseCard} blueprint={blueprint} onClose={vi.fn()} />,
      { mockClient: createMockCogniteClient() }
    );
    // No evaluation result yet: the card does not evaluate rules on its own.
    expect(screen.getByText(/5\.48/)).not.toHaveStyle({ color: "#22c55e" });

    rerender(
      <TimeSeriesCard
        card={baseCard}
        blueprint={blueprint}
        ruleOutputs={[{ id: "rg-1", expression: "latest_value > 4.8", fill: "#22c55e" }]}
        onClose={vi.fn()}
      />
    );
    expect(screen.getByText(/5\.48/)).toHaveStyle({ color: "#22c55e" });
  });

  it("shows empty copy for 3 month trend period", async () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    trendQuery.data = [];

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.click(screen.getByRole("button", { name: "3 months" }));
    expect(screen.getByText("No datapoints in the last 3 months")).toBeInTheDocument();
  });

  it("omits connector line when anchor is too close to card", () => {
    detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
    const cardWithNearAnchor = {
      ...baseCard,
      linkAnchor: { x: 121, y: 81 },
      position: { x: 120, y: 80 },
    };

    const { container } = renderWithProviders(
      <TimeSeriesCard card={cardWithNearAnchor} onClose={vi.fn()} />,
      { mockClient: createMockCogniteClient() }
    );

    expect(container.querySelector("svg line")).not.toBeInTheDocument();
  });

  it("formats latest reading with unit for numeric values", () => {
    detailQuery.data = {
      externalId: "tag-pressure",
      name: "Pressure",
      unit: "psi",
      isString: false,
    };
    latestQuery.data = new Map([["tag-pressure", { value: 12.5, timestamp: Date.now() }]]);

    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText(/12\.5/)).toBeInTheDocument();
    expect(screen.getByText("12.50 psi")).toBeInTheDocument();
  });

  describe("unit of the current reading", () => {
    it("uses the catalog symbol of the latest value, like the tag on the blueprint", () => {
      unitCatalogState.catalog = new Map([["temperature:deg_c", "°C"]]);
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      latestQuery.data = new Map([
        [
          "tag-pressure",
          { value: 12.5, timestamp: Date.now(), unit: "degC", unitExternalId: "temperature:deg_c" },
        ],
      ]);
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(screen.getByText("12.50 °C")).toBeInTheDocument();
    });

    it("resolves the instance unitExternalId when the latest value has none", () => {
      unitCatalogState.catalog = new Map([["pressure:psi", "psi"]]);
      detailQuery.data = {
        externalId: "tag-pressure",
        name: "Pressure",
        unitExternalId: "pressure:psi",
        isString: false,
      };
      latestQuery.data = new Map([["tag-pressure", { value: 12.5, timestamp: Date.now() }]]);
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(screen.getByText("12.50 psi")).toBeInTheDocument();
    });

    it("shows no unit when none is known or the instance unit is not text", () => {
      detailQuery.data = {
        externalId: "tag-pressure",
        name: "Pressure",
        unit: { space: "cdf_cdm_units", externalId: "pressure:psi" },
        isString: false,
      };
      latestQuery.data = new Map([["tag-pressure", { value: 12.5, timestamp: Date.now() }]]);
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(screen.getByText("12.50")).toBeInTheDocument();
    });
  });

  describe("Unit property row", () => {
    const rowValue = (label: string) => screen.getByText(label).nextElementSibling;

    it("reads like the current reading: the catalog symbol of the unit relation", () => {
      unitCatalogState.catalog = new Map([["temperature:deg_f", "°F"]]);
      detailQuery.data = {
        externalId: "tag-pressure",
        name: "Pressure",
        unit: { space: "cdf_cdm_units", externalId: "temperature:deg_f" },
        isString: false,
      };
      latestQuery.data = new Map([["tag-pressure", { value: 275.262, timestamp: Date.now() }]]);
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(rowValue("Unit")).toHaveTextContent("°F");
      expect(screen.getByText("275.26 °F")).toBeInTheDocument();
    });

    it("falls back to the source unit text of the reading, repaired", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      latestQuery.data = new Map([
        ["tag-pressure", { value: 275.262, timestamp: Date.now(), unit: "Â°F" }],
      ]);
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(rowValue("Unit")).toHaveTextContent(/^°F$/);
      expect(screen.getByText("275.26 °F")).toBeInTheDocument();
    });

    it("shows a dash only when there is no unit at all", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      latestQuery.data = new Map([["tag-pressure", { value: 1, timestamp: Date.now() }]]);
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(rowValue("Unit")).toHaveTextContent("—");
    });

    it("repairs the source unit property and leaves other properties as they are", () => {
      detailQuery.data = {
        externalId: "tag-pressure",
        name: "Pressure",
        sourceUnit: "mÂ³/h",
        sourceId: "Âx",
        isString: false,
      };
      localStorage.setItem(tsFieldStorageKey, JSON.stringify(["sourceUnit", "sourceId"]));
      viewPropsQuery.data = [
        { identifier: "sourceUnit", category: "scalar", dmDisplayName: "Source unit" },
        { identifier: "sourceId", category: "scalar", dmDisplayName: "Source id" },
      ];
      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      expect(rowValue("Source unit")).toHaveTextContent("m³/h");
      expect(rowValue("Source id")).toHaveTextContent("Âx");
    });
  });

  describe("Customize: Show unit (on the tag)", () => {
    let ornate: CogniteOrnate;
    let chip: Konva.Node;

    const addShape = (id: string, attrs: Record<string, unknown>) => {
      ornate.addShape([new Rect({ id, type: "RECT", width: 60, height: 20, ...attrs })]);
      return ornate.getNodeById(id, { silent: true }) as Konva.Node;
    };

    beforeEach(() => {
      mountOrnateContainer("ts-card-host");
      ornate = new CogniteOrnate({ container: "#ts-card-host" });
      chip = addShape("shape-ts-1", { coreTimeseriesExternalId: "tag-pressure" });
      ornate.history.rebase();
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      latestQuery.data = new Map([["tag-pressure", { value: 1, timestamp: Date.now() }]]);
    });

    afterEach(() => {
      ornate.destroy();
      document.body.innerHTML = "";
    });

    const renderCard = (canEdit: boolean) => {
      ornate.readOnly = !canEdit;
      const ornateViewerRef = createRef<CogniteOrnate | undefined>() as {
        current: CogniteOrnate | undefined;
      };
      ornateViewerRef.current = ornate;
      return renderWithProviders(
        <TimeSeriesCard card={baseCard} onClose={vi.fn()} ornateViewerRef={ornateViewerRef} />,
        { mockClient: createMockCogniteClient() }
      );
    };

    const openCustomize = () => userEvent.click(screen.getByLabelText("Customize"));

    it("has no unit switch in the card body", () => {
      renderCard(true);
      expect(screen.queryByLabelText("Show unit")).not.toBeInTheDocument();
    });

    it("is on by default and turns the tag's unit off as one undo step", async () => {
      renderCard(true);
      await openCustomize();
      expect(screen.getByRole("region", { name: "On the tag" })).toBeInTheDocument();
      expect(screen.getByText("Card fields")).toBeInTheDocument();
      const toggle = screen.getByLabelText("Show unit");
      expect(toggle).toBeChecked();

      await userEvent.click(toggle);
      expect(chip.attrs.hideUnit).toBe(true);
      expect(toggle).not.toBeChecked();
      expect(ornate.history.getState()).toMatchObject({ undoDepth: 1, undoLabel: "Hide unit" });

      // Undo from anywhere (the keyboard) flips the switch back.
      act(() => {
        ornate.history.undo();
      });
      expect(chip.attrs).not.toHaveProperty("hideUnit");
      expect(screen.getByLabelText("Show unit")).toBeChecked();

      act(() => {
        ornate.history.redo();
      });
      expect(screen.getByLabelText("Show unit")).not.toBeChecked();
    });

    it("keeps the unit in the card's own current reading", async () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", unit: "psi" };
      latestQuery.data = new Map([
        ["tag-pressure", { value: 12.5, timestamp: Date.now(), unit: "psi" }],
      ]);
      renderCard(true);
      await openCustomize();
      await userEvent.click(screen.getByLabelText("Show unit"));
      expect(screen.getByText("12.50 psi")).toBeInTheDocument();
    });

    it("is not offered to viewers, who keep their card fields", async () => {
      renderCard(false);
      await openCustomize();
      expect(screen.queryByLabelText("Show unit")).not.toBeInTheDocument();
      expect(screen.getByText("Card fields")).toBeInTheDocument();
    });

    it("is not offered when the card has no viewer, or the shape is not a chip", async () => {
      const first = renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });
      await openCustomize();
      expect(screen.queryByLabelText("Show unit")).not.toBeInTheDocument();
      first.unmount();

      chip.setAttr("manualLink", "timeseries");
      renderCard(true);
      await openCustomize();
      expect(screen.queryByLabelText("Show unit")).not.toBeInTheDocument();
    });

    it("is disabled with the lock reason while the tag is locked", async () => {
      chip.setAttr("locked", true);
      renderCard(true);
      await openCustomize();
      expect(screen.getByLabelText("Show unit")).toBeDisabled();
      const section = screen.getByRole("region", { name: "On the tag" });
      expect(section.querySelector("[data-disabled-reason]")).toHaveAttribute(
        "data-disabled-reason",
        "Locked — unlock to edit"
      );
    });
  });

  describe("leader line connector", () => {
    it("renders connector outside the card wrapper in a sibling overlay", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      const cardWithAnchor = {
        ...baseCard,
        linkAnchor: { x: 600, y: 300 },
        position: { x: 120, y: 80 },
      };

      renderWithProviders(<TimeSeriesCard card={cardWithAnchor} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });

      const overlay = screen.getByTestId("timeseries-connector-overlay");
      const wrapper = screen.getByTestId("timeseries-card-wrapper");
      expect(overlay).toBeInTheDocument();
      expect(wrapper).toBeInTheDocument();
      // Line SVG is inside overlay, NOT inside wrapper
      expect(overlay.querySelector("svg line")).toBeInTheDocument();
      expect(wrapper.querySelector("svg line")).not.toBeInTheDocument();
      expect(wrapper).not.toContainElement(overlay);
    });

    it("ends connector line at nearest rect edge, not center", () => {
      detailQuery.data = { externalId: "tag-pressure", name: "Pressure", isString: false };
      const shapeRect = { x: 550, y: 200, width: 80, height: 60 };
      const card = {
        ...baseCard,
        position: { x: 100, y: 150 },
      };

      const { container } = renderWithProviders(
        <TimeSeriesCard card={card} shapeRect={shapeRect} onClose={vi.fn()} />,
        { mockClient: createMockCogniteClient() }
      );

      const line = container.querySelector("svg line");
      expect(line).toBeInTheDocument();
      // Nearest shape edge to card (card width 380, right edge = 480) is x=550 (shape.x)
      // Shape center would be 590, not 550.
      expect(Number(line!.getAttribute("x2"))).toBe(550);
      expect(Number(line!.getAttribute("x1"))).toBe(480);
    });

    it("renders empty placeholder when visible field has no value on the timeseries", () => {
      detailQuery.data = {
        externalId: "tag-pressure",
        name: "Pressure",
        isString: false,
      };
      localStorage.setItem(tsFieldStorageKey, JSON.stringify(["unit", "source"]));
      viewPropsQuery.data = [
        { identifier: "unit", category: "direct_relation", dmDisplayName: "Unit" },
        { identifier: "source", category: "scalar", dmDisplayName: "Source" },
      ];

      renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
        mockClient: createMockCogniteClient(),
      });

      expect(screen.getByText("Unit")).toBeInTheDocument();
      expect(screen.getByText("Source")).toBeInTheDocument();
      const dashes = screen.getAllByText("—");
      expect(dashes.length).toBeGreaterThanOrEqual(2);
    });
  });
});
