import { canvasRuleGroupResultsAtom, latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { getAppSettingsFromNode, resolvedAppView } from "@/Blueprint/service/app-settings.service";
import { activeBlueprintAtom, pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";
import { RULE_DETAIL_KEYS } from "@/Blueprint/utils/card-field-groups";
import {
  buildViewCardFieldStorageKey,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";
import { selectedShapesAtom } from "@/ornate/state";
import {
  makeBlueprintDefinition,
  makeCanvasShape,
  makeRule,
  makeRuleGroup,
} from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useEffect } from "react";
import { RecoilRoot, useSetRecoilState } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { Sidebar } from "./Sidebar";
import { updatesTabRequestAtom } from "./state";

// The test stand-in for cogs.js renders no tooltip, so what each tab hands to it is recorded.
vi.mock("@cognite/cogs.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@cognite/cogs.js")>();
  return {
    ...actual,
    Tooltip: ({
      content,
      enterDelay,
      disabled,
      children,
    }: {
      content?: ReactNode;
      enterDelay?: number;
      disabled?: boolean;
      children?: ReactNode;
    }) => (
      <span
        data-testid="tooltip-anchor"
        data-tooltip={typeof content === "string" ? content : undefined}
        data-enter-delay={enterDelay}
        data-tooltip-disabled={disabled ? "true" : "false"}
      >
        {children}
      </span>
    ),
  };
});

// The Updates tab has its own tests; here it only has to be mounted, told it is showing and scrolled.
vi.mock("@/Blueprint/components/BlueprintUpdatesTab/BlueprintUpdatesTab", () => ({
  BlueprintUpdatesTab: ({
    updates,
    scrollTo,
    onScrollHandled,
  }: {
    updates: { setTabOpen: (open: boolean) => void };
    scrollTo?: { sheetId?: string; nonce: number };
    onScrollHandled?: () => void;
  }) => {
    const { setTabOpen } = updates;
    useEffect(() => {
      setTabOpen(true);
      return () => setTabOpen(false);
    }, [setTabOpen]);
    return (
      <div data-testid="sidebar-updates" data-scroll-to={scrollTo?.sheetId ?? ""}>
        <button type="button" onClick={onScrollHandled}>
          Scrolled
        </button>
      </div>
    );
  },
}));

// Child sidebar panel; stubbed to isolate tab switching and selection behavior in unit tests.
vi.mock("@/Blueprint/Inspector", () => ({
  Inspector: () => <div data-testid="sidebar-inspector" />,
}));

// Child sidebar panel; stubbed to isolate tab switching and selection behavior in unit tests.
vi.mock("@/Blueprint/Navigator", () => ({
  Navigator: () => <div data-testid="sidebar-navigator" />,
}));

// Child sidebar panel; stubbed to isolate tab switching and selection behavior in unit tests.
vi.mock("@/Blueprint/RuleGroupDrawer/RuleGroupsDrawer", () => ({
  RuleGroupsDrawer: () => <div data-testid="sidebar-rule-groups" />,
}));

const tsRuleGroup = makeRuleGroup({
  id: "rg-ts",
  name: "High pressure",
  rules: [
    makeRule({
      id: "r-ts",
      type: "single",
      expression: "value > 100",
      output: { fill: "#ff0000" },
      propertyBinding: [
        {
          space: "sp",
          view: "TimeSeries",
          version: "v1",
          property: "value",
          extractor: "CURRENT_VALUE",
        },
      ],
    }),
  ],
});

const assetRuleGroup = makeRuleGroup({
  id: "rg-asset",
  name: "Asset alert",
  rules: [
    makeRule({
      id: "r-asset",
      expression: "x > 0",
      output: { fill: "#ff8800" },
    }),
  ],
});

let requestNonce = 0;

function RequestUpdatesTab({ sheetId }: { sheetId?: string }) {
  const setRequest = useSetRecoilState(updatesTabRequestAtom);
  return (
    <button type="button" onClick={() => setRequest({ sheetId, nonce: ++requestNonce })}>
      Request updates
    </button>
  );
}

function SelectShape() {
  const setSelected = useSetRecoilState(selectedShapesAtom);
  return (
    <button
      type="button"
      onClick={() => setSelected([{ id: () => "shape-1", attrs: { id: "shape-1" } }] as never)}
    >
      Select shape
    </button>
  );
}

function makeUpdates(extra: Partial<BlueprintUpdates> = {}): BlueprintUpdates {
  return {
    sheets: [],
    newCount: 0,
    checked: true,
    checking: false,
    lastChecked: undefined,
    selectedRowId: undefined,
    popover: undefined,
    sheetViews: {},
    accept: vi.fn(),
    decline: vi.fn(),
    acceptSheet: vi.fn(),
    declineSheet: vi.fn(),
    acceptAll: vi.fn(),
    declineAll: vi.fn(),
    refresh: vi.fn(),
    review: vi.fn(),
    setTabOpen: vi.fn(),
    hoverRow: vi.fn(),
    selectRow: vi.fn(),
    focusRow: vi.fn(),
    focusSheet: vi.fn(),
    setSheetView: vi.fn(),
    closePopover: vi.fn(),
    ...extra,
  };
}

function renderSidebar(
  recoilInit?: (set: (atom: unknown, val: unknown) => void) => void,
  options?: {
    includeOnHide?: boolean;
    updates?: BlueprintUpdates;
    isVisible?: boolean;
    extra?: ReactNode;
  }
) {
  const onHide = vi.fn();
  const onShapeClicked = vi.fn();
  const onOpenTimeSeriesCard = vi.fn();
  const onOpenAssetCard = vi.fn();
  const sidebarProps = {
    shapes: [],
    externalId: "bp-1",
    onAddFile: vi.fn(),
    onExistingFileClicked: vi.fn(),
    onExistingAssetClicked: vi.fn(),
    onShapeClicked,
    onOpenPopulateTimeSeries: vi.fn(),
    onOpenTimeSeriesCard,
    onOpenAssetCard,
    ...(options?.includeOnHide === false ? {} : { onHide }),
    updates: options?.updates,
    isVisible: options?.isVisible,
  };
  return {
    onHide,
    onShapeClicked,
    onOpenTimeSeriesCard,
    onOpenAssetCard,
    ...renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(
            activeBlueprintAtom,
            makeBlueprintDefinition({
              externalId: "bp-1",
              ornateShapes: [
                makeCanvasShape({
                  attrs: { id: "f1", type: "FILE_URL", fileName: "doc.pdf" },
                }),
                makeCanvasShape({
                  attrs: {
                    id: "ts-1",
                    type: "RECT",
                    coreTimeseriesExternalId: "tag-1",
                    coreTimeseriesName: "Tag 1",
                  },
                }),
                makeCanvasShape({
                  attrs: {
                    id: "asset-1",
                    type: "RECT",
                    coreAssetExternalId: "asset-ext-1",
                    coreAssetName: "Pump A",
                  },
                }),
              ],
              ruleGroups: [tsRuleGroup, assetRuleGroup],
              shapeRuleGroups: { "ts-1": ["rg-ts"], "asset-1": ["rg-asset"] },
            })
          );
          recoilInit?.(set as (atom: unknown, val: unknown) => void);
        }}
      >
        <Sidebar {...sidebarProps} />
        {options?.extra}
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    ),
  };
}

describe("Sidebar", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("shows navigator on data tab when nothing is selected", () => {
    renderSidebar();
    expect(screen.getByTestId("sidebar-navigator")).toBeInTheDocument();
  });

  it("switches to inspector when a shape is selected", () => {
    renderSidebar((set) => {
      set(selectedShapesAtom, [{ id: () => "shape-1", attrs: { id: "shape-1" } }]);
    });
    expect(screen.getByTestId("sidebar-inspector")).toBeInTheDocument();
  });

  it("scrolls the data tab while the inspector shows, and leaves the navigator its own scrolling", () => {
    const overflowOf = (testId: string) =>
      window.getComputedStyle(screen.getByTestId(testId).parentElement as HTMLElement).overflowY;

    const { unmount } = renderSidebar((set) => {
      set(selectedShapesAtom, [{ id: () => "shape-1", attrs: { id: "shape-1" } }]);
    });
    expect(overflowOf("sidebar-inspector")).toBe("auto");
    unmount();

    renderSidebar();
    expect(overflowOf("sidebar-navigator")).toBe("hidden");
  });

  it("switches to rules tab and shows rule drawer", async () => {
    renderSidebar();
    await userEvent.click(screen.getByRole("button", { name: /Rules/i }));
    expect(screen.getByTestId("sidebar-rule-groups")).toBeInTheDocument();
  });

  it("shows alerts badge from canvas results when eval atom publish was skipped", () => {
    renderSidebar((set) => {
      set(latestRuleEvaluationAtom, []);
      set(canvasRuleGroupResultsAtom, {
        "ts-1": [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
      });
    });

    const alertsTab = screen.getByRole("button", { name: /Alerts/i });
    expect(alertsTab).toHaveTextContent("1");
  });

  it("shows alerts from canvas results when group is enabled in pending toggle snapshot only", () => {
    const recoilBlueprint = makeBlueprintDefinition({
      externalId: "bp-1",
      ornateShapes: [
        makeCanvasShape({
          attrs: {
            id: "ts-1",
            type: "RECT",
            coreTimeseriesExternalId: "tag-1",
            coreTimeseriesName: "Tag 1",
          },
        }),
      ],
      ruleGroups: [{ ...tsRuleGroup, enabled: false }],
      shapeRuleGroups: { "ts-1": ["rg-ts"] },
    });
    pendingRuleGraphSnapshotRef.current = {
      ...recoilBlueprint,
      ruleGroups: [{ ...tsRuleGroup, enabled: true }],
    };

    renderSidebar((set) => {
      set(activeBlueprintAtom, recoilBlueprint);
      set(latestRuleEvaluationAtom, []);
      set(canvasRuleGroupResultsAtom, {
        "ts-1": [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
      });
    });

    const alertsTab = screen.getByRole("button", { name: /Alerts/i });
    expect(alertsTab).toHaveTextContent("1");
  });

  it("shows TS alerts from canvas-fired groups without shapeRuleGroups assignment", () => {
    renderSidebar((set) => {
      set(
        activeBlueprintAtom,
        makeBlueprintDefinition({
          externalId: "bp-1",
          ornateShapes: [
            makeCanvasShape({
              attrs: {
                id: "ts-1",
                type: "RECT",
                coreTimeseriesExternalId: "SITE_A.L4.CO.FN8AX247",
                coreTimeseriesName: "Tag 1",
              },
            }),
          ],
          ruleGroups: [tsRuleGroup],
          shapeRuleGroups: {},
        })
      );
      set(latestRuleEvaluationAtom, []);
      set(canvasRuleGroupResultsAtom, {
        "ts-1": [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
      });
    });

    const alertsTab = screen.getByRole("button", { name: /Alerts/i });
    expect(alertsTab).toHaveTextContent("1");
  });

  it("shows TS alerts for range exceedance expression with or keyword", () => {
    const rangeGroup = makeRuleGroup({
      id: "rg-range",
      name: "Operating limit range",
      rules: [
        makeRule({
          id: "r-range",
          type: "single",
          expression: "latest_value < 20 or latest_value > 100",
          output: { fill: "#ef4444" },
          propertyBinding: [
            {
              space: "sp",
              view: "TimeSeries",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
        }),
      ],
    });
    renderSidebar((set) => {
      set(
        activeBlueprintAtom,
        makeBlueprintDefinition({
          externalId: "bp-1",
          ornateShapes: [
            makeCanvasShape({
              attrs: {
                id: "ts-1",
                type: "RECT",
                coreTimeseriesExternalId: "tag-1",
                coreTimeseriesName: "Tag 1",
              },
            }),
          ],
          ruleGroups: [rangeGroup],
          shapeRuleGroups: {},
        })
      );
      set(latestRuleEvaluationAtom, []);
      set(canvasRuleGroupResultsAtom, {
        "ts-1": [
          {
            id: "rg-range",
            expression: "latest_value < 20 or latest_value > 100",
            fill: "#ef4444",
          },
        ],
      });
    });

    const alertsTab = screen.getByRole("button", { name: /Alerts/i });
    expect(alertsTab).toHaveTextContent("1");
  });

  it("shows alerts tab with empty exceedance copy", async () => {
    renderSidebar((set) => {
      set(latestRuleEvaluationAtom, []);
    });
    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    expect(screen.getByText(/Time series \(0\)/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /Time series \(0\)/i }));
    expect(screen.getByText("No active exceedances.")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /Assets \(0\)/i }));
    expect(screen.getAllByText("No active exceedances.")).toHaveLength(2);
  });

  it("renders timeseries alerts and opens shape on click", async () => {
    const { onShapeClicked, onOpenTimeSeriesCard } = renderSidebar((set) => {
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "ts-1",
          output: [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Time series \(1\)/i }));

    await userEvent.click(screen.getByText("High pressure"));
    expect(onShapeClicked).toHaveBeenCalledWith("ts-1");
    expect(onOpenTimeSeriesCard).toHaveBeenCalled();
  });

  it("renders grouped asset alerts with expand/collapse and opens asset card", async () => {
    const { onShapeClicked, onOpenAssetCard } = renderSidebar((set) => {
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "asset-1",
          output: [{ id: "rg-asset", expression: "x > 0", fill: "#ff8800" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Assets \(1\)/i }));

    const expandBtn = screen.getByRole("button", { name: /Expand assets/i });
    await userEvent.click(expandBtn);
    await userEvent.click(screen.getByText("Pump A"));

    expect(onShapeClicked).toHaveBeenCalledWith("asset-1");
    expect(onOpenAssetCard).toHaveBeenCalled();
  });

  describe("asset alert rule details", () => {
    const assetCardFieldStorageKey = buildViewCardFieldStorageKey(
      "asset-card-fields",
      resolvedAppView(getAppSettingsFromNode(), "Asset")
    );

    beforeEach(() => {
      localStorage.clear();
    });

    async function openAssetAlerts(metadata?: Record<string, string>) {
      renderSidebar((set) => {
        set(latestRuleEvaluationAtom, [
          {
            shapeKey: "asset-1",
            output: [{ id: "rg-asset", expression: "x > 0", fill: "#ff8800", metadata }],
            errors: [],
          },
        ]);
      });
      await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
      await userEvent.click(screen.getByRole("button", { name: /Assets \(1\)/i }));
    }

    it("shows the rule details the asset card shows by default, on the rule group", async () => {
      await openAssetAlerts({ basis: "Safety limit exceeded" });

      expect(screen.getByText("Basis").nextElementSibling).toHaveTextContent(
        "Safety limit exceeded"
      );
      expect(screen.getByText("Reference").nextElementSibling).toHaveTextContent("—");
      expect(screen.queryByText("Component")).not.toBeInTheDocument();
    });

    it("uses the choices saved on the asset card, not the time series card's", async () => {
      writeStoredCardFieldChoices(assetCardFieldStorageKey, {
        [RULE_DETAIL_KEYS.basis]: false,
        [RULE_DETAIL_KEYS.component]: true,
      });
      writeStoredCardFieldChoices(
        buildViewCardFieldStorageKey(
          "timeseries-card-fields",
          resolvedAppView(getAppSettingsFromNode(), "Time Series")
        ),
        { [RULE_DETAIL_KEYS.basis]: true, [RULE_DETAIL_KEYS.component]: false }
      );

      await openAssetAlerts({ basis: "Safety limit exceeded", component: "Seal" });

      expect(screen.queryByText("Safety limit exceeded")).not.toBeInTheDocument();
      expect(screen.getByText("Seal")).toBeInTheDocument();
    });

    it("shows none when every rule detail is hidden on the asset card", async () => {
      writeStoredCardFieldChoices(
        assetCardFieldStorageKey,
        Object.fromEntries(Object.values(RULE_DETAIL_KEYS).map((key) => [key, false]))
      );

      await openAssetAlerts({ basis: "Safety limit exceeded" });

      expect(screen.queryByText("Basis")).not.toBeInTheDocument();
    });

    it("keeps the time series list on the time series card's choices", async () => {
      writeStoredCardFieldChoices(assetCardFieldStorageKey, {
        [RULE_DETAIL_KEYS.basis]: false,
      });
      renderSidebar((set) => {
        set(latestRuleEvaluationAtom, [
          {
            shapeKey: "ts-1",
            output: [
              {
                id: "rg-ts",
                expression: "value > 100",
                fill: "#ff0000",
                metadata: { basis: "Ts basis" },
              },
            ],
            errors: [],
          },
        ]);
      });
      await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
      await userEvent.click(screen.getByRole("button", { name: /Time series \(1\)/i }));

      expect(screen.getByText("Ts basis")).toBeInTheDocument();
    });
  });

  it("shows high-risk alert badge styling when alerts are present", async () => {
    renderSidebar((set) => {
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "ts-1",
          output: [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    const alertsTab = screen.getByRole("button", { name: /Alerts/i });
    expect(alertsTab).toHaveTextContent("1");
  });

  it("calls onHide from hide sidebar button", async () => {
    const { onHide } = renderSidebar();
    await userEvent.click(screen.getByLabelText("Hide sidebar"));
    expect(onHide).toHaveBeenCalledOnce();
  });

  it("omits hide button when onHide is not provided", () => {
    renderSidebar(undefined, { includeOnHide: false });
    expect(screen.queryByLabelText("Hide sidebar")).not.toBeInTheDocument();
  });

  it("switches back to data tab from rules tab", async () => {
    renderSidebar();
    await userEvent.click(screen.getByRole("button", { name: /Rules/i }));
    expect(screen.getByTestId("sidebar-rule-groups")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /Data/i }));
    expect(screen.getByTestId("sidebar-navigator")).toBeInTheDocument();
  });

  it("collapses expanded asset alerts", async () => {
    renderSidebar((set) => {
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "asset-1",
          output: [{ id: "rg-asset", expression: "x > 0", fill: "#ff8800" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Assets \(1\)/i }));
    await userEvent.click(screen.getByRole("button", { name: /Expand assets/i }));
    await userEvent.click(screen.getByRole("button", { name: /Collapse assets/i }));
    expect(screen.queryByText("Pump A")).not.toBeInTheDocument();
  });

  it("shows zero fired timeseries alerts when rules do not exceed thresholds", async () => {
    renderSidebar((set) => {
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "ts-1",
          output: [{ id: "rg-ts", expression: "value <= 10" }],
          errors: [],
        },
      ]);
    });
    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    expect(screen.getByText(/Time series \(0\)/)).toBeInTheDocument();
  });

  it("shows timeseries alert basis metadata when present", async () => {
    renderSidebar((set) => {
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "ts-1",
          output: [
            {
              id: "rg-ts",
              expression: "value > 100",
              fill: "#ff0000",
              metadata: { basis: "Safety limit exceeded" },
            },
          ],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Time series \(1\)/i }));
    expect(screen.getByText(/Safety limit exceeded/i)).toBeInTheDocument();
  });

  describe("time series alert rule details", () => {
    const tsCardFieldStorageKey = buildViewCardFieldStorageKey(
      "timeseries-card-fields",
      resolvedAppView(getAppSettingsFromNode(), "Time Series")
    );

    beforeEach(() => {
      localStorage.clear();
    });

    async function openTsAlerts(metadata?: Record<string, string>) {
      renderSidebar((set) => {
        set(latestRuleEvaluationAtom, [
          {
            shapeKey: "ts-1",
            output: [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000", metadata }],
            errors: [],
          },
        ]);
      });
      await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
      await userEvent.click(screen.getByRole("button", { name: /Time series \(1\)/i }));
    }

    it("shows the empty placeholder for basis and reference the rule doesn't have", async () => {
      await openTsAlerts();

      expect(screen.getByText("Basis").nextElementSibling).toHaveTextContent("—");
      expect(screen.getByText("Reference").nextElementSibling).toHaveTextContent("—");
    });

    it("uses the rule detail choices saved on the time series card", async () => {
      writeStoredCardFieldChoices(tsCardFieldStorageKey, {
        [RULE_DETAIL_KEYS.basis]: false,
        [RULE_DETAIL_KEYS.component]: true,
      });

      await openTsAlerts({ basis: "Safety limit exceeded", component: "Seal" });

      expect(screen.queryByText("Safety limit exceeded")).not.toBeInTheDocument();
      expect(screen.getByText("Reference")).toBeInTheDocument();
      expect(screen.getByText("Seal")).toBeInTheDocument();
    });

    it("follows rule detail toggles made on a card while open", async () => {
      await openTsAlerts({ basis: "Safety limit exceeded", units: "bar" });
      expect(screen.getByText("Safety limit exceeded")).toBeInTheDocument();

      act(() =>
        writeStoredCardFieldChoices(tsCardFieldStorageKey, {
          [RULE_DETAIL_KEYS.basis]: false,
          [RULE_DETAIL_KEYS.documentReference]: false,
          [RULE_DETAIL_KEYS.units]: true,
        })
      );

      expect(screen.queryByText("Safety limit exceeded")).not.toBeInTheDocument();
      expect(screen.queryByText("Reference")).not.toBeInTheDocument();
      expect(screen.getByText("bar")).toBeInTheDocument();
    });

    it("hides the rule details when every rule detail is turned off", async () => {
      writeStoredCardFieldChoices(tsCardFieldStorageKey, {
        [RULE_DETAIL_KEYS.basis]: false,
        [RULE_DETAIL_KEYS.documentReference]: false,
      });

      await openTsAlerts({ basis: "Safety limit exceeded" });

      expect(screen.getByText("High pressure")).toBeInTheDocument();
      expect(screen.queryByText("Basis")).not.toBeInTheDocument();
      expect(screen.queryByText("—")).not.toBeInTheDocument();
    });

    it("does not take a missing basis from an unpaired rule of the same group", async () => {
      renderSidebar((set) => {
        set(
          activeBlueprintAtom,
          makeBlueprintDefinition({
            externalId: "bp-1",
            ornateShapes: [
              makeCanvasShape({
                attrs: {
                  id: "ts-1",
                  type: "RECT",
                  coreTimeseriesExternalId: "tag-1",
                  coreTimeseriesName: "Tag 1",
                },
              }),
            ],
            ruleGroups: [
              {
                ...tsRuleGroup,
                rules: [
                  ...tsRuleGroup.rules,
                  makeRule({
                    id: "r-ts-high-high",
                    expression: "value > 200",
                    output: { fill: "#ff0000" },
                    metadata: { basis: "Imported operating limit basis" },
                  }),
                ],
              },
            ],
            shapeRuleGroups: { "ts-1": ["rg-ts"] },
          })
        );
        set(latestRuleEvaluationAtom, [
          {
            shapeKey: "ts-1",
            output: [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
            errors: [],
          },
        ]);
      });

      await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
      await userEvent.click(screen.getByRole("button", { name: /Time series \(1\)/i }));

      expect(screen.queryByText("Imported operating limit basis")).not.toBeInTheDocument();
      expect(screen.getByText("Basis").nextElementSibling).toHaveTextContent("—");
    });
  });

  it("labels diagram markup alerts using parent file URL name", async () => {
    renderSidebar((set) => {
      set(
        activeBlueprintAtom,
        makeBlueprintDefinition({
          externalId: "bp-1",
          ornateShapes: [
            makeCanvasShape({
              attrs: { id: "f1", type: "FILE_URL", fileName: "P&ID.pdf" },
            }),
            makeCanvasShape({
              attrs: {
                id: "markup-1",
                type: "RECT",
                name: "drawing",
                parentFileId: "f1",
                coreAssetExternalId: "asset-ext-1",
              },
            }),
          ],
          ruleGroups: [assetRuleGroup],
          shapeRuleGroups: { "markup-1": ["rg-asset"] },
        })
      );
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "markup-1",
          output: [{ id: "rg-asset", expression: "x > 0", fill: "#ff8800" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Assets \(1\)/i }));
    await userEvent.click(screen.getByRole("button", { name: /Expand assets/i }));
    expect(screen.getByText(/P&ID\.pdf · markup/i)).toBeInTheDocument();
  });

  it("falls back to generic diagram markup label when parent file is missing", async () => {
    renderSidebar((set) => {
      set(
        activeBlueprintAtom,
        makeBlueprintDefinition({
          externalId: "bp-1",
          ornateShapes: [
            makeCanvasShape({
              attrs: {
                id: "markup-orphan",
                type: "LINE",
                name: "drawing",
                coreAssetExternalId: "asset-ext-2",
              },
            }),
          ],
          ruleGroups: [assetRuleGroup],
          shapeRuleGroups: { "markup-orphan": ["rg-asset"] },
        })
      );
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "markup-orphan",
          output: [{ id: "rg-asset", expression: "x > 0", fill: "#ff8800" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Assets \(1\)/i }));
    await userEvent.click(screen.getByRole("button", { name: /Expand assets/i }));
    expect(screen.getByText("Diagram markup")).toBeInTheDocument();
  });

  it("uses document markup label when parent file has no fileName", async () => {
    renderSidebar((set) => {
      set(
        activeBlueprintAtom,
        makeBlueprintDefinition({
          externalId: "bp-1",
          ornateShapes: [
            makeCanvasShape({
              attrs: { id: "f2", type: "FILE_URL" },
            }),
            makeCanvasShape({
              attrs: {
                id: "markup-2",
                type: "CIRCLE",
                name: "drawing",
                parentFileId: "f2",
                coreAssetExternalId: "asset-ext-3",
              },
            }),
          ],
          ruleGroups: [assetRuleGroup],
          shapeRuleGroups: { "markup-2": ["rg-asset"] },
        })
      );
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "markup-2",
          output: [{ id: "rg-asset", expression: "x > 0", fill: "#ff8800" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    await userEvent.click(screen.getByRole("button", { name: /Assets \(1\)/i }));
    await userEvent.click(screen.getByRole("button", { name: /Expand assets/i }));
    expect(screen.getByText("Document · markup")).toBeInTheDocument();
  });

  it("shows empty alerts when blueprint is not loaded", async () => {
    renderSidebar((set) => {
      set(activeBlueprintAtom, undefined);
      set(latestRuleEvaluationAtom, [
        {
          shapeKey: "ts-1",
          output: [{ id: "rg-ts", expression: "value > 100", fill: "#ff0000" }],
          errors: [],
        },
      ]);
    });

    await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));
    expect(screen.getByText(/Time series \(0\)/)).toBeInTheDocument();
    expect(screen.getByText(/Assets \(0\)/)).toBeInTheDocument();
  });
  describe("tab names", () => {
    const tabs = ["Data", "Rules", "Alerts", "Updates"] as const;

    it("are the accessible names of the tabs, without a native title", () => {
      renderSidebar(undefined, { updates: makeUpdates({ newCount: 2 }) });

      for (const name of tabs) {
        const tab = screen.getByRole("button", { name });
        expect(tab).toHaveAttribute("aria-label", name);
        expect(tab).not.toHaveAttribute("title");
      }
    });

    it("sit in a tooltip with no delay on every tab that only shows its icon", () => {
      renderSidebar(undefined, { updates: makeUpdates() });

      const anchors = screen.getAllByTestId("tooltip-anchor");
      expect(anchors.map((anchor) => anchor.dataset.tooltip)).toEqual([
        "Data",
        "Rules",
        "Alerts",
        "Updates",
      ]);
      for (const anchor of anchors) expect(anchor.dataset.enterDelay).toBe("0");
      expect(anchors.map((anchor) => anchor.dataset.tooltipDisabled)).toEqual([
        "true",
        "false",
        "false",
        "false",
      ]);
    });

    it("hide the tooltip of the open tab, whose name is on the tab, and show it on the one left", async () => {
      renderSidebar(undefined, { updates: makeUpdates() });

      await userEvent.click(screen.getByRole("button", { name: "Alerts" }));

      const anchors = screen.getAllByTestId("tooltip-anchor");
      expect(anchors.map((anchor) => anchor.dataset.tooltipDisabled)).toEqual([
        "false",
        "false",
        "true",
        "false",
      ]);
    });

    it("only the open tab shows its name on the tab itself", () => {
      renderSidebar(undefined, { updates: makeUpdates() });

      const visible = (name: string) =>
        Array.from(screen.getByRole("button", { name }).querySelectorAll("span")).some(
          (span) => span.textContent === name && !span.classList.contains("hidden")
        );
      expect(visible("Data")).toBe(true);
      expect(visible("Rules")).toBe(false);
      expect(visible("Alerts")).toBe(false);
      expect(visible("Updates")).toBe(false);
    });
  });

  describe("selecting a shape", () => {
    const openTab = async (name: string) => {
      await userEvent.click(screen.getByRole("button", { name }));
    };

    it.each(["Data", "Alerts"])("switches to Data from %s", async (tab) => {
      renderSidebar(undefined, { updates: makeUpdates(), extra: <SelectShape /> });
      await openTab(tab);

      await userEvent.click(screen.getByRole("button", { name: "Select shape" }));

      expect(screen.getByTestId("sidebar-inspector")).toBeInTheDocument();
      expect(screen.queryByText(/No active exceedances/)).not.toBeInTheDocument();
      expect(screen.getByRole("button", { name: "Data" })).toHaveAttribute("aria-selected", "true");
    });

    it("stays on Rules, which shows the rule groups of the selected shape", async () => {
      renderSidebar(undefined, { updates: makeUpdates(), extra: <SelectShape /> });
      await openTab("Rules");

      await userEvent.click(screen.getByRole("button", { name: "Select shape" }));

      expect(screen.getByRole("button", { name: "Rules" })).toHaveAttribute(
        "aria-selected",
        "true"
      );
      expect(screen.getByTestId("sidebar-rule-groups")).toBeVisible();
      expect(screen.queryByTestId("sidebar-inspector")).not.toBeInTheDocument();
    });

    it("stays on Updates, where clicking a highlighted box is part of the review", async () => {
      renderSidebar(undefined, { updates: makeUpdates(), extra: <SelectShape /> });
      await openTab("Updates");

      await userEvent.click(screen.getByRole("button", { name: "Select shape" }));

      expect(screen.getByRole("button", { name: "Updates" })).toHaveAttribute(
        "aria-selected",
        "true"
      );
      expect(screen.queryByTestId("sidebar-inspector")).not.toBeInTheDocument();
    });
  });

  describe("Updates tab", () => {
    it("is there for editors only", () => {
      const { unmount } = renderSidebar();
      expect(screen.queryByRole("button", { name: /Updates/i })).not.toBeInTheDocument();
      unmount();

      renderSidebar(undefined, { updates: makeUpdates() });
      expect(screen.getByRole("button", { name: /Updates/i })).toBeInTheDocument();
    });

    it("counts only the new changes, in blue, and is grey with 0 when there are none", () => {
      const { unmount } = renderSidebar(undefined, { updates: makeUpdates({ newCount: 3 }) });
      const badge = screen.getByRole("button", { name: /Updates/i }).lastElementChild;
      expect(badge).toHaveTextContent("3");
      expect(badge).toHaveClass("bg-blue-600");
      unmount();

      renderSidebar(undefined, { updates: makeUpdates({ newCount: 0 }) });
      const grey = screen.getByRole("button", { name: /Updates/i }).lastElementChild;
      expect(grey).toHaveTextContent("0");
      expect(grey).toHaveClass("bg-gray-200");
    });

    it("shows the tab, which tells the hook it is showing, and the hook that it is gone on leaving", async () => {
      const updates = makeUpdates();
      renderSidebar(undefined, { updates });
      expect(screen.queryByTestId("sidebar-updates")).not.toBeInTheDocument();

      await userEvent.click(screen.getByRole("button", { name: /Updates/i }));
      expect(screen.getByTestId("sidebar-updates")).toBeInTheDocument();
      expect(updates.setTabOpen).toHaveBeenLastCalledWith(true);

      await userEvent.click(screen.getByRole("button", { name: /Rules/i }));
      expect(screen.queryByTestId("sidebar-updates")).not.toBeInTheDocument();
      expect(updates.setTabOpen).toHaveBeenLastCalledWith(false);
    });

    it("opens, scrolled to a sheet, when an entry point asks for it", async () => {
      renderSidebar(undefined, {
        updates: makeUpdates(),
        extra: <RequestUpdatesTab sheetId="sheet-b" />,
      });

      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));

      expect(screen.getByTestId("sidebar-updates")).toHaveAttribute("data-scroll-to", "sheet-b");
    });

    it("opens from an entry point even when another tab is showing", async () => {
      renderSidebar(undefined, { updates: makeUpdates(), extra: <RequestUpdatesTab /> });
      await userEvent.click(screen.getByRole("button", { name: /Alerts/i }));

      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));

      expect(screen.getByTestId("sidebar-updates")).toBeInTheDocument();
    });

    it("scrolls once per request: the request is gone once the tab has handled it", async () => {
      renderSidebar(undefined, {
        updates: makeUpdates(),
        extra: <RequestUpdatesTab sheetId="sheet-b" />,
      });
      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));
      expect(screen.getByTestId("sidebar-updates")).toHaveAttribute("data-scroll-to", "sheet-b");

      await userEvent.click(screen.getByRole("button", { name: "Scrolled" }));

      expect(screen.getByTestId("sidebar-updates")).toHaveAttribute("data-scroll-to", "");
    });

    it("forgets a request the tab never handled when the user leaves it", async () => {
      renderSidebar(undefined, {
        updates: makeUpdates(),
        extra: <RequestUpdatesTab sheetId="sheet-b" />,
      });
      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));

      await userEvent.click(screen.getByRole("button", { name: "Rules" }));
      await userEvent.click(screen.getByRole("button", { name: "Updates" }));

      expect(screen.getByTestId("sidebar-updates")).toHaveAttribute("data-scroll-to", "");
    });

    it("opens for a new request even when the atom still holds the one a previous blueprint made", async () => {
      renderSidebar((set) => set(updatesTabRequestAtom, { sheetId: "old-sheet", nonce: 1 }), {
        updates: makeUpdates(),
        extra: <RequestUpdatesTab sheetId="sheet-b" />,
      });
      // The stale request is not acted on at mount.
      expect(screen.queryByTestId("sidebar-updates")).not.toBeInTheDocument();
      requestNonce = 1;

      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));

      expect(screen.getByTestId("sidebar-updates")).toHaveAttribute("data-scroll-to", "sheet-b");
    });

    it("ignores an entry point for a viewer, who has no Updates tab", async () => {
      renderSidebar(undefined, { extra: <RequestUpdatesTab /> });

      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));

      expect(screen.queryByTestId("sidebar-updates")).not.toBeInTheDocument();
      expect(screen.getByTestId("sidebar-navigator")).toBeInTheDocument();
    });

    it("stays on Updates when a shape is selected on a sheet", async () => {
      renderSidebar(undefined, { updates: makeUpdates(), extra: <SelectShape /> });
      await userEvent.click(screen.getByRole("button", { name: /Updates/i }));

      await userEvent.click(screen.getByRole("button", { name: "Select shape" }));

      expect(screen.getByTestId("sidebar-updates")).toBeInTheDocument();
      expect(screen.queryByTestId("sidebar-inspector")).not.toBeInTheDocument();
    });

    it("isn't showing while the sidebar is hidden", async () => {
      const updates = makeUpdates();
      const { unmount } = renderSidebar(undefined, { updates });
      await userEvent.click(screen.getByRole("button", { name: /Updates/i }));
      expect(screen.getByTestId("sidebar-updates")).toBeInTheDocument();
      unmount();

      renderSidebar(undefined, {
        updates: makeUpdates(),
        isVisible: false,
        extra: <RequestUpdatesTab />,
      });
      await userEvent.click(screen.getByRole("button", { name: "Request updates" }));

      expect(screen.queryByTestId("sidebar-updates")).not.toBeInTheDocument();
    });
  });
});
