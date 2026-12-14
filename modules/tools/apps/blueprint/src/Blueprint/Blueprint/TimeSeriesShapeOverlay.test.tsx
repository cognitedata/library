import { applyTsRuleTintKonvaAttrs } from "@/Blueprint/utils/canvas-rule-apply";
import type { CogniteOrnate } from "@/ornate";
import { textFramePaint } from "@/ornate/shapes/text/text-frame";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import type Konva from "konva";
import { createRef } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { TimeSeriesShapeOverlay } from "./TimeSeriesShapeOverlay";

const syncTsRuleTintOverlayMock = vi.hoisted(() => vi.fn());

const latestQueryState = vi.hoisted(() => ({
  isPending: false,
  isSuccess: true,
  isError: false,
  data: new Map<
    string,
    {
      value: number;
      timestamp: number;
      isString: boolean;
      unit?: string;
      unitExternalId?: string;
    }
  >(),
}));

const unitCatalogState = vi.hoisted(() => ({ catalog: new Map<string, string>() }));

// Consumed via a direct hook import; stubbed so the catalog is deterministic without CDF.
vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => unitCatalogState.catalog,
}));

// Consumed via a direct hook import; stubbing it provides deterministic query state without live CDF queries.
vi.mock("@/Blueprint/hooks/useQuery/timeSeriesLatestCache", () => ({
  // Readings keyed by space and externalId; the fixtures here are keyed by externalId.
  useTimeSeriesLatestReadings: () => {
    const byExternalId = (key: string) => key.split("\u0000")[1] ?? key;
    const data = latestQueryState.data;
    return {
      readings: {
        get: (key: string) => data.get(byExternalId(key)),
        has: (key: string) => data.has(byExternalId(key)),
        size: data.size,
      },
      status: latestQueryState.isPending
        ? "pending"
        : latestQueryState.isError
          ? "error"
          : "success",
      dataUpdatedAt: 0,
    };
  },
}));

// Static canvas utility import; stubbed so the test can observe overlay synchronization calls.
vi.mock("@/Blueprint/utils/canvas-rule-apply", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/Blueprint/utils/canvas-rule-apply")>()),
  repositionTsRuleTintOverlay: vi.fn(),
  syncTsRuleTintOverlay: syncTsRuleTintOverlayMock,
}));

function createMainLayer() {
  return {
    batchDraw: vi.fn(),
    draw: vi.fn(),
    find: vi.fn((arg: string | ((node: Konva.Node) => boolean)) => {
      if (typeof arg === "string") return [];
      return [];
    }),
    findOne: vi.fn().mockReturnValue(null),
    getChildren: vi.fn().mockReturnValue([]),
    add: vi.fn(),
  };
}

function mockOrnateViewer(stage: Konva.Stage) {
  const eventTarget = { on: vi.fn(), off: vi.fn() };
  return {
    stage,
    SAVE_EVENT: "save-event",
    transformer: eventTarget,
    layers: { main: createMainLayer() },
    export: () => [],
  } as unknown as CogniteOrnate;
}

function mockStageWithTsNode(extraAttrs: Record<string, unknown> = {}) {
  const node = {
    id: () => "ts-shape-1",
    attrs: {
      coreTimeseriesExternalId: "ts-101",
      coreTimeseriesUnit: "psi",
      ...extraAttrs,
    },
    visible: () => true,
    getLayer: () => ({ batchDraw: vi.fn() }),
    getClientRect: () => ({ x: 0, y: 0, width: 100, height: 40 }),
    setAttrs: vi.fn(),
    moveToTop: vi.fn(),
  };
  return {
    on: vi.fn(),
    off: vi.fn(),
    find: vi.fn((selector: string) => {
      if (selector === ".drawing") return [node];
      return [];
    }),
    batchDraw: vi.fn(),
    container: () => ({
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
      style: { cursor: "" },
    }),
  } as unknown as Konva.Stage;
}

/** The evaluation's result for the chip: rule group rg-1 fired green. */
const firedGreen = (shapeId: string) =>
  shapeId === "ts-shape-1"
    ? [{ id: "rg-1", expression: "latest_value > 4.8", fill: "#22c55e" }]
    : undefined;

function buildProps(
  overrides?: Partial<Parameters<typeof TimeSeriesShapeOverlay>[0]>,
  nodeAttrs?: Record<string, unknown>
) {
  const stage = mockStageWithTsNode(nodeAttrs);
  const ornateViewer = createRef<CogniteOrnate | undefined>();
  ornateViewer.current = mockOrnateViewer(stage);

  return {
    ornateViewer,
    isStageReadyForTs: false,
    loadSessionId: "",
    onTsPipelineSettled: vi.fn(),
    ...overrides,
  };
}

describe("TimeSeriesShapeOverlay component", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    latestQueryState.isPending = false;
    latestQueryState.isSuccess = true;
    latestQueryState.isError = false;
    latestQueryState.data = new Map();
    unitCatalogState.catalog = new Map();
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      cb(0);
      return 1;
    });
    vi.stubGlobal("cancelAnimationFrame", vi.fn());
  });

  it("mounts without DOM output (returns null)", () => {
    const props = buildProps();
    const { container } = renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
    expect(container.firstChild).toBeNull();
  });

  it("registers SAVE_EVENT listener when ornate viewer is present", () => {
    const props = buildProps();
    renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
    expect(props.ornateViewer.current?.stage.on).toHaveBeenCalledWith(
      "save-event",
      expect.any(Function)
    );
  });

  it("calls onTsPipelineSettled when stage is ready with no timeseries bindings", () => {
    const onTsPipelineSettled = vi.fn();
    const stage = {
      on: vi.fn(),
      off: vi.fn(),
      find: vi.fn().mockReturnValue([]),
      batchDraw: vi.fn(),
      container: () => ({
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
        style: { cursor: "" },
      }),
    } as unknown as Konva.Stage;
    const ornateViewer = createRef<CogniteOrnate | undefined>();
    ornateViewer.current = mockOrnateViewer(stage);

    renderWithProviders(
      <TimeSeriesShapeOverlay
        ornateViewer={ornateViewer}
        isStageReadyForTs
        loadSessionId="load-1"
        onTsPipelineSettled={onTsPipelineSettled}
      />
    );

    expect(onTsPipelineSettled).toHaveBeenCalled();
  });

  it("destroys rule tints whose time-series shape is no longer bound", () => {
    const orphan = { id: () => "ts-rule-tint-deleted-shape", destroy: vi.fn() };
    const live = { id: () => "ts-rule-tint-ts-shape-1", destroy: vi.fn() };
    const props = buildProps();
    const layer = props.ornateViewer.current!.layers.main as unknown as ReturnType<
      typeof createMainLayer
    >;
    layer.find.mockImplementation((arg: string | ((node: Konva.Node) => boolean)) =>
      typeof arg === "function" ? [orphan, live].filter((n) => arg(n as unknown as Konva.Node)) : []
    );

    renderWithProviders(<TimeSeriesShapeOverlay {...props} />);

    expect(orphan.destroy).toHaveBeenCalled();
    expect(live.destroy).not.toHaveBeenCalled();
  });

  it("tints the chip with the rule evaluation's result for the shape", () => {
    latestQueryState.data = new Map([
      ["ts-101", { value: 5.48, timestamp: Date.now(), isString: false }],
    ]);
    const blueprint = makeBlueprintDefinition({
      shapeRuleGroups: { "ts-shape-1": ["rg-1"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-1",
          tags: ["ts-101"],
          rules: [
            makeRule({
              expression: "latest_value > 4.8",
              propertyBinding: [
                {
                  extractor: "CURRENT_VALUE",
                  property: "latest_value",
                } as never,
              ],
              output: { fill: "#22c55e" },
            }),
          ],
        }),
      ],
    });

    // Without an evaluation result the overlay does not colour on its own.
    renderWithProviders(<TimeSeriesShapeOverlay {...buildProps({ blueprint })} />);
    expect(syncTsRuleTintOverlayMock).not.toHaveBeenCalledWith(
      expect.anything(),
      "ts-shape-1",
      "#22c55e"
    );

    renderWithProviders(
      <TimeSeriesShapeOverlay {...buildProps({ blueprint, ruleOutputsFor: firedGreen })} />
    );
    expect(syncTsRuleTintOverlayMock).toHaveBeenCalledWith(
      expect.anything(),
      "ts-shape-1",
      "#22c55e"
    );
  });

  describe("value text", () => {
    const blueprint = makeBlueprintDefinition({
      shapeRuleGroups: { "ts-shape-1": ["rg-1"] },
      ruleGroups: [
        makeRuleGroup({
          id: "rg-1",
          tags: ["ts-101"],
          rules: [makeRule({ expression: "latest_value > 4.8", output: { fill: "#22c55e" } })],
        }),
      ],
    });

    const valueTextsAdded = (props: ReturnType<typeof buildProps>) =>
      vi
        .mocked(props.ornateViewer.current!.layers.main.add)
        .mock.calls.map(([node]) => node.attrs)
        .filter((attrs) => attrs.id === "ts-value-overlay-ts-shape-1");

    beforeEach(() => {
      latestQueryState.data = new Map([
        ["ts-101", { value: 5.48, timestamp: Date.now(), isString: false }],
      ]);
    });

    it("shows the latest value on a time series chip", () => {
      const props = buildProps({ blueprint });
      renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
      expect(valueTextsAdded(props)).toContainEqual(expect.objectContaining({ text: "5.48 psi" }));
    });

    describe("unit on the tag", () => {
      const reading = { value: 42.7, timestamp: Date.now(), isString: false };

      it("shows the unit of the series on a chip that never saved one", () => {
        latestQueryState.data = new Map([["ts-101", { ...reading, unit: "psi" }]]);
        const props = buildProps({ blueprint }, { coreTimeseriesUnit: "" });
        renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
        expect(valueTextsAdded(props)).toContainEqual(
          expect.objectContaining({ text: "42.70 psi" })
        );
      });

      it("prefers the catalog symbol of the series unit over its unit text", () => {
        unitCatalogState.catalog = new Map([["temperature:deg_c", "°C"]]);
        latestQueryState.data = new Map([
          ["ts-101", { ...reading, unit: "degC", unitExternalId: "temperature:deg_c" }],
        ]);
        const props = buildProps({ blueprint }, { coreTimeseriesUnit: "" });
        renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
        expect(valueTextsAdded(props)).toContainEqual(
          expect.objectContaining({ text: "42.70 °C" })
        );
      });

      it("falls back to the saved unit and ignores a saved unit that is not text", () => {
        latestQueryState.data = new Map([["ts-101", reading]]);
        const saved = buildProps({ blueprint }, { coreTimeseriesUnit: "bar" });
        renderWithProviders(<TimeSeriesShapeOverlay {...saved} />);
        expect(valueTextsAdded(saved)).toContainEqual(
          expect.objectContaining({ text: "42.70 bar" })
        );

        const object = buildProps({ blueprint }, { coreTimeseriesUnit: { externalId: "x" } });
        renderWithProviders(<TimeSeriesShapeOverlay {...object} />);
        expect(valueTextsAdded(object)).toContainEqual(expect.objectContaining({ text: "42.70" }));
      });

      it("repairs a source unit that was misdecoded upstream", () => {
        latestQueryState.data = new Map([
          ["ts-101", { value: 275.262, timestamp: Date.now(), isString: false, unit: "Â°F" }],
        ]);
        const props = buildProps({ blueprint }, { coreTimeseriesUnit: "" });
        renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
        expect(valueTextsAdded(props)).toContainEqual(
          expect.objectContaining({ text: "275.26 °F" })
        );
      });

      it("repairs a misdecoded unit saved on the chip", () => {
        latestQueryState.data = new Map([["ts-101", reading]]);
        const props = buildProps({ blueprint }, { coreTimeseriesUnit: "mÂ³/h" });
        renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
        expect(valueTextsAdded(props)).toContainEqual(
          expect.objectContaining({ text: "42.70 m³/h" })
        );
      });

      describe("per-tag Hide unit", () => {
        const lastText = (props: ReturnType<typeof buildProps>) =>
          valueTextsAdded(props).at(-1)?.text;

        beforeEach(() => {
          latestQueryState.data = new Map([["ts-101", { ...reading, unit: "psi" }]]);
        });

        it("shows the unit when the chip has no hideUnit attr", () => {
          const props = buildProps({ blueprint });
          renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
          expect(lastText(props)).toBe("42.70 psi");
        });

        it("reads the value alone on a chip with hideUnit", () => {
          const props = buildProps({ blueprint }, { hideUnit: true });
          renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
          expect(lastText(props)).toBe("42.70");
        });

        it("repaints when the stage saves after the attr changed (edit, undo, redo)", () => {
          const props = buildProps({ blueprint });
          renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
          const stage = props.ornateViewer.current!.stage;
          const onSave = vi.mocked(stage.on).mock.calls.find(([name]) => name === "save-event")![1];
          const node = stage.find(".drawing")[0];

          node.attrs.hideUnit = true;
          onSave({} as never);
          expect(lastText(props)).toBe("42.70");

          node.attrs.hideUnit = undefined;
          onSave({} as never);
          expect(lastText(props)).toBe("42.70 psi");
        });

        it("does not give a drawing linked to the series a value, with or without hideUnit", () => {
          for (const hideUnit of [undefined, true]) {
            const props = buildProps({ blueprint }, { manualLink: "timeseries", hideUnit });
            renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
            expect(valueTextsAdded(props)).toEqual([]);
          }
        });
      });

      it("does not write the unit to the shape", () => {
        latestQueryState.data = new Map([["ts-101", { ...reading, unit: "psi" }]]);
        const props = buildProps({ blueprint }, { coreTimeseriesUnit: "" });
        renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
        const node = props.ornateViewer.current!.stage.find(".drawing")[0];
        expect(node.attrs.coreTimeseriesUnit).toBe("");
        for (const [attrs] of vi.mocked(node.setAttrs).mock.calls) {
          expect(attrs).not.toHaveProperty("coreTimeseriesUnit");
        }
      });
    });

    it("never shows a value on a drawing linked to the series, but tints it like a chip", () => {
      const props = buildProps(
        { blueprint, ruleOutputsFor: firedGreen },
        { manualLink: "timeseries" }
      );
      renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
      expect(valueTextsAdded(props)).toEqual([]);
      expect(syncTsRuleTintOverlayMock).toHaveBeenCalledWith(
        expect.anything(),
        "ts-shape-1",
        "#22c55e"
      );
    });

    it("paints linked text's own background with chip alpha, without a value or a tint sibling", () => {
      const props = buildProps(
        { blueprint, ruleOutputsFor: firedGreen },
        { type: "TEXT", manualLink: "timeseries", fill: "#FFFFFF" }
      );
      renderWithProviders(<TimeSeriesShapeOverlay {...props} />);
      const node = props.ornateViewer.current!.stage.find(".drawing")[0];
      expect(textFramePaint(node)).toEqual(applyTsRuleTintKonvaAttrs("#22c55e"));
      expect(node.attrs.fill).toBe("#FFFFFF");
      expect(valueTextsAdded(props)).toEqual([]);
      expect(syncTsRuleTintOverlayMock).not.toHaveBeenCalled();
    });
  });
});
