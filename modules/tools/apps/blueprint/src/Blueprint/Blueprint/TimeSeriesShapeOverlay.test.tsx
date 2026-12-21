import type { CogniteOrnate } from "@/ornate";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import type Konva from "konva";
import type { MutableRefObject } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { TimeSeriesShapeOverlay } from "./TimeSeriesShapeOverlay";

const syncTsRuleTintOverlayMock = vi.hoisted(() => vi.fn());
const latestQueryState = vi.hoisted(() => ({
  isPending: false,
  isSuccess: true,
  isError: false,
  data: new Map<string, { value: number; timestamp: number; isString: boolean; unit?: string }>(),
}));

vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => new Map<string, string>(),
}));

vi.mock("@/Blueprint/hooks/useQuery/timeSeriesLatestCache", () => ({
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

vi.mock("@/Blueprint/utils/canvas-rule-apply", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/Blueprint/utils/canvas-rule-apply")>()),
  repositionTsRuleTintOverlay: vi.fn(),
  syncTsRuleTintOverlay: syncTsRuleTintOverlayMock,
}));

function buildProps(
  overrides?: Partial<Parameters<typeof TimeSeriesShapeOverlay>[0]>,
  nodeAttrs: Record<string, unknown> = {}
) {
  const node = {
    id: () => "ts-shape-1",
    attrs: { coreTimeseriesExternalId: "ts-101", coreTimeseriesUnit: "psi", ...nodeAttrs },
    visible: () => true,
    getLayer: () => ({ batchDraw: vi.fn() }),
    getClientRect: () => ({ x: 0, y: 0, width: 100, height: 40 }),
    setAttrs: vi.fn(),
    moveToTop: vi.fn(),
  };
  const stage = {
    on: vi.fn(),
    off: vi.fn(),
    find: vi.fn((selector: string) => (selector === ".drawing" ? [node] : [])),
    batchDraw: vi.fn(),
    container: () => ({
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
      style: { cursor: "" },
    }),
  } as unknown as Konva.Stage;
  const ornateViewer: MutableRefObject<CogniteOrnate | undefined> = {
    current: {
      stage,
      SAVE_EVENT: "save-event",
      transformer: { on: vi.fn(), off: vi.fn() },
      layers: {
        main: {
          batchDraw: vi.fn(),
          draw: vi.fn(),
          find: vi.fn(() => []),
          findOne: vi.fn().mockReturnValue(null),
          getChildren: vi.fn().mockReturnValue([]),
          add: vi.fn(),
        },
      },
      export: () => [],
    } as unknown as CogniteOrnate,
  };
  return {
    ornateViewer,
    isStageReadyForTs: false,
    loadSessionId: "",
    onTsPipelineSettled: vi.fn(),
    ...overrides,
  };
}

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

describe("TimeSeriesShapeOverlay component", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    latestQueryState.data = new Map([
      ["ts-101", { value: 5.48, timestamp: Date.now(), isString: false, unit: "psi" }],
    ]);
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      cb(0);
      return 1;
    });
    vi.stubGlobal("cancelAnimationFrame", vi.fn());
  });

  it("tints the chip only when rule evaluation returns a result", () => {
    renderWithProviders(<TimeSeriesShapeOverlay {...buildProps({ blueprint })} />);
    expect(syncTsRuleTintOverlayMock).not.toHaveBeenCalledWith(
      expect.anything(),
      "ts-shape-1",
      "#22c55e"
    );

    const firedGreen = (id: string) =>
      id === "ts-shape-1"
        ? [{ id: "rg-1", expression: "latest_value > 4.8", fill: "#22c55e" }]
        : undefined;
    renderWithProviders(
      <TimeSeriesShapeOverlay {...buildProps({ blueprint, ruleOutputsFor: firedGreen })} />
    );
    expect(syncTsRuleTintOverlayMock).toHaveBeenCalledWith(
      expect.anything(),
      "ts-shape-1",
      "#22c55e"
    );
  });

  it("renders latest value with unit and respects hideUnit", () => {
    const withUnit = buildProps({ blueprint });
    renderWithProviders(<TimeSeriesShapeOverlay {...withUnit} />);
    const added = vi
      .mocked(withUnit.ornateViewer.current!.layers.main.add)
      .mock.calls.map(([n]) => n.attrs);
    expect(added).toContainEqual(
      expect.objectContaining({ id: "ts-value-overlay-ts-shape-1", text: "5.48 psi" })
    );

    const hidden = buildProps({ blueprint }, { hideUnit: true });
    renderWithProviders(<TimeSeriesShapeOverlay {...hidden} />);
    const hiddenAdded = vi
      .mocked(hidden.ornateViewer.current!.layers.main.add)
      .mock.calls.map(([n]) => n.attrs);
    expect(hiddenAdded).toContainEqual(
      expect.objectContaining({ id: "ts-value-overlay-ts-shape-1", text: "5.48" })
    );
  });
});
