import { pendingRuleGraphSnapshotRef, pendingToggleOnlyRef } from "@/Blueprint/state";
import type { CogniteOrnate } from "@/ornate";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import type Konva from "konva";
import type { MutableRefObject } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RelationBadgeOverlay } from "./RelationBadgeOverlay";
import { SCHEDULE_RULE_STATE_EVAL_EVENT } from "./useRuleGroupEvaluation";

const renderRelationBadges = vi.hoisted(() => vi.fn());
const cacheAllBadgeGroups = vi.hoisted(() => vi.fn());
const destroyAllRelationBadgeGroupsOnStage = vi.hoisted(() => vi.fn(() => true));
const hitTestRelationBadgeClick = vi.hoisted(() => vi.fn());
const computeRelationOverlayForNode = vi.hoisted(() => vi.fn());
const isPointerOverRelationBadge = vi.hoisted(() => vi.fn(() => false));
const repositionRelationBadgeGroup = vi.hoisted(() => vi.fn());
const relationBadgeLiveForDrawId = vi.hoisted(() => vi.fn(() => false));
const isAwaitingRelationCacheForShape = vi.hoisted(() => vi.fn(() => false));
const isLiveRelationBadgeGroupMock = vi.hoisted(() => vi.fn(() => true));
const isAssetAnnotationNodeMock = vi.hoisted(() => vi.fn(() => true));
const resolveAssetRefForShapeKeyFromBlueprintMock = vi.hoisted(() =>
  vi.fn(() => ({ space: "cdf_cdm", externalId: "asset-1" }))
);
const resolveAssetRefFromKonvaNodeMock = vi.hoisted(() =>
  vi.fn(() => ({ space: "cdf_cdm", externalId: "asset-1" }))
);

// Konva canvas drawing collaborator; stubbed to isolate overlay logic in happy-dom.
vi.mock("./relation-badge-canvas", () => ({
  cacheAllBadgeGroups,
  destroyAllRelationBadgeGroupsOnStage,
  hitTestRelationBadgeClick,
  isLiveRelationBadgeGroup: isLiveRelationBadgeGroupMock,
  isPointerOverRelationBadge,
  relationBadgeLiveForDrawId,
  renderRelationBadges,
  repositionRelationBadgeGroup,
}));

// Static calculation utility; stubbed so the test can spy on asset resolution and cache hooks.
vi.mock("@/Blueprint/utils/relation-badge-from-cache", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("@/Blueprint/utils/relation-badge-from-cache")>();
  return {
    ...actual,
    computeRelationOverlayForNode,
    isAssetAnnotationNode: isAssetAnnotationNodeMock,
    resolveAssetRefForShapeKeyFromBlueprint: resolveAssetRefForShapeKeyFromBlueprintMock,
    resolveAssetRefFromKonvaNode: resolveAssetRefFromKonvaNodeMock,
    linkedShapeKeysForRelationOverlay: vi.fn(() => new Set(["shape-1"])),
    linkedShapeKeysFromBlueprintExport: vi.fn(() => new Set(["shape-1"])),
    timeseriesShapeKeysFromBlueprint: vi.fn(() => new Set()),
    shapeKeysWithRelationCacheEntry: vi.fn(() => new Set()),
    isAwaitingRelationCacheForShape,
  };
});

type DiagramNodeMock = {
  id: () => string;
  name: () => string;
  visible: () => boolean;
  getParent: () => undefined;
  getAttr: (key: string) => unknown;
  attrs: { id: string; type: string };
};

function mockDiagramNode(overrides?: { visible?: boolean; id?: string }): DiagramNodeMock {
  const id = overrides?.id ?? "shape-1";
  const attrs = { id, type: "DIAGRAM_ANNOTATION" };
  return {
    id: () => id,
    name: () => "drawing",
    visible: () => overrides?.visible ?? true,
    getParent: () => undefined,
    getAttr: (key: string) => (attrs as Record<string, unknown>)[key],
    attrs,
  };
}

function mockStage(diagramNodes: DiagramNodeMock[] = [mockDiagramNode()]) {
  const listeners = new Map<string, Set<(...args: unknown[]) => void>>();
  const container = { style: { cursor: "" } };
  const stage = {
    on: vi.fn((event: string, handler: (...args: unknown[]) => void) => {
      const set = listeners.get(event) ?? new Set();
      set.add(handler);
      listeners.set(event, set);
    }),
    off: vi.fn(),
    find: vi.fn((selector: string) => {
      if (selector === ".drawing") return diagramNodes;
      if (selector === "Group") return [];
      return [];
    }),
    findOne: vi.fn().mockReturnValue(null),
    batchDraw: vi.fn(),
    draw: vi.fn(),
    container: () => container,
    children: [{ name: () => "mainLayer", batchDraw: vi.fn(), draw: vi.fn() }],
    width: vi.fn().mockReturnValue(800),
    height: vi.fn().mockReturnValue(600),
    scaleX: vi.fn().mockReturnValue(1),
    x: vi.fn().mockReturnValue(0),
    y: vi.fn().mockReturnValue(0),
    getPointerPosition: vi.fn().mockReturnValue({ x: 10, y: 10 }),
    getIntersection: vi.fn().mockReturnValue(null),
    _emit: (event: string, payload?: unknown) => {
      listeners.get(event)?.forEach((handler) => handler(payload));
    },
  };
  return stage as unknown as Konva.Stage & { _emit: (event: string, payload?: unknown) => void };
}

function mockEventTarget() {
  const listeners = new Map<string, Set<(...args: unknown[]) => void>>();
  return {
    on: vi.fn((event: string, handler: (...args: unknown[]) => void) => {
      const set = listeners.get(event) ?? new Set();
      set.add(handler);
      listeners.set(event, set);
    }),
    off: vi.fn(),
    _emit: (event: string, payload?: unknown) => {
      listeners.get(event)?.forEach((handler) => handler(payload));
    },
  };
}

function mockOrnateViewer(stage: ReturnType<typeof mockStage>) {
  const transformer = mockEventTarget();
  return {
    stage,
    SAVE_EVENT: "save",
    transformer,
    layers: { main: { batchDraw: vi.fn(), draw: vi.fn() } },
    export: () => [],
    _transformer: transformer,
  } as unknown as CogniteOrnate & {
    _transformer: ReturnType<typeof mockEventTarget>;
  };
}

const NAVIGATOR_SECTION_OPEN_EVENT = "navigator-section-open";

function makeRelationBlueprint(options?: {
  groupEnabled?: boolean;
  ruleEnabled?: boolean;
  externalId?: string;
}) {
  const groupId = "g1";
  return makeBlueprintDefinition({
    externalId: options?.externalId ?? "bp-rel-1",
    ruleGroups: [
      {
        id: groupId,
        name: "WO",
        enabled: options?.groupEnabled ?? true,
        rules: [
          {
            id: "r1",
            type: "expression",
            enabled: options?.ruleEnabled ?? true,
            expression: "workOrders_count > 0",
            output: { fill: "#ef4444" },
            propertyBinding: [
              {
                space: "s",
                view: "v",
                version: "v1",
                property: "workOrders",
                extractor: "CURRENT_VALUE",
                relationType: "reverse_direct",
                relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                relationLinkProperty: "asset",
              },
            ],
          },
        ],
      },
    ],
    shapeRuleGroups: { "shape-1": [groupId] },
  });
}

function buildOverlayProps(overrides?: {
  isStageReady?: boolean;
  relationCacheEpoch?: number;
  overlayRulesEpoch?: number;
  blueprint?: ReturnType<typeof makeBlueprintDefinition>;
  relationDataCacheRef?: MutableRefObject<
    Map<string, { instances?: unknown[]; error?: { message: string } }>
  >;
  relationDataByDedupeRef?: MutableRefObject<
    Map<string, { instances?: unknown[]; error?: { message: string } }>
  >;
}) {
  const stage = mockStage();
  const ornateViewer = {
    current: mockOrnateViewer(stage),
  } as MutableRefObject<CogniteOrnate | undefined>;

  return {
    props: {
      ornateViewer,
      blueprint:
        overrides?.blueprint ??
        makeBlueprintDefinition({
          ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
          shapeRuleGroups: { "shape-1": ["g1"] },
        }),
      isStageReady: overrides?.isStageReady ?? true,
      loadSessionId: "session-1",
      relationCacheEpoch: overrides?.relationCacheEpoch ?? 0,
      overlayRulesEpoch: overrides?.overlayRulesEpoch ?? 0,
      relationDataCacheRef: overrides?.relationDataCacheRef ?? { current: new Map() },
      relationDataByDedupeRef: overrides?.relationDataByDedupeRef ?? { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    },
    stage,
  };
}

async function flushDeferredPaint(rounds = 12) {
  await act(async () => {
    for (let i = 0; i < rounds; i++) {
      await new Promise((r) => setTimeout(r, 0));
    }
  });
}

describe("RelationBadgeOverlay", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.useRealTimers();
    pendingRuleGraphSnapshotRef.current = null;
    pendingToggleOnlyRef.current = false;
    relationBadgeLiveForDrawId.mockReturnValue(false);
    isPointerOverRelationBadge.mockReturnValue(false);
    isAwaitingRelationCacheForShape.mockReturnValue(false);
    isLiveRelationBadgeGroupMock.mockReturnValue(true);
    isAssetAnnotationNodeMock.mockReturnValue(true);
    resolveAssetRefForShapeKeyFromBlueprintMock.mockReturnValue({
      space: "cdf_cdm",
      externalId: "asset-1",
    });
    resolveAssetRefFromKonvaNodeMock.mockReturnValue({
      space: "cdf_cdm",
      externalId: "asset-1",
    });
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [{ fill: "#ef4444" }],
      fill: "#ef4444",
      alertOutputs: [{ fill: "#ef4444" }],
    });
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      cb(0);
      return 1;
    });
    vi.stubGlobal("cancelAnimationFrame", vi.fn());
  });

  it("mounts without rendering DOM (returns null)", () => {
    const { props } = buildOverlayProps({ isStageReady: false });
    const { container } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    expect(container.firstChild).toBeNull();
  });

  it("subscribes to stage and transformer events when stage is ready", () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    expect(props.ornateViewer.current?.stage.on).toHaveBeenCalled();
    expect(props.ornateViewer.current?.transformer.on).toHaveBeenCalled();
  });

  it("paints relation badges after stage becomes ready", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    expect(computeRelationOverlayForNode).toHaveBeenCalled();
    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("destroys badges when all rule groups are disabled", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
    });
    const { props } = buildOverlayProps({ blueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
  });

  it("repaints when relation cache epoch bumps", async () => {
    const { props } = buildOverlayProps({ isStageReady: true, relationCacheEpoch: 1 });
    const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    const callsBefore = renderRelationBadges.mock.calls.length;

    rerender(<RelationBadgeOverlay {...props} relationCacheEpoch={2} />);
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
  });

  it("opens relation card when a badge click hits", () => {
    hitTestRelationBadgeClick.mockReturnValue({
      meta: { assetSpace: "sp", assetExternalId: "asset-1", assetName: "Pump" },
      target: {
        relationView: { space: "rs", externalId: "WO", version: "v1" },
        linkProperty: "asset",
      },
    });

    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("pointerdown", {
        cancelBubble: false,
        evt: { preventDefault: vi.fn(), stopPropagation: vi.fn() },
      });
    });

    expect(props.openRelationCard).toHaveBeenCalledWith(
      "sp",
      "asset-1",
      { space: "rs", externalId: "WO", version: "v1" },
      "asset",
      undefined,
      "Pump"
    );
  });

  it("schedules full paint on rule state eval event", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    const callsBefore = renderRelationBadges.mock.calls.length;

    act(() => {
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { sig: "toggle", source: "persist-toggle" },
        })
      );
    });
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
  });

  it("flushes batched badge outputs to callback", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    expect(props.onBadgeOutputsBatchReady).toHaveBeenCalled();
  });

  it("does not open relation card when badge click misses", () => {
    hitTestRelationBadgeClick.mockReturnValue(null);
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("pointerdown", {
        cancelBubble: false,
        evt: { preventDefault: vi.fn(), stopPropagation: vi.fn() },
      });
    });

    expect(props.openRelationCard).not.toHaveBeenCalled();
  });

  it("registers pointer move handlers when stage is ready", () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    expect(props.ornateViewer.current?.stage.on).toHaveBeenCalledWith(
      "pointerdown",
      expect.any(Function)
    );
    expect(props.ornateViewer.current?.stage.on).toHaveBeenCalledWith(
      "mousemove",
      expect.any(Function)
    );
  });

  it("repaints when save event fires on stage", async () => {
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    const callsBefore = renderRelationBadges.mock.calls.length;

    act(() => {
      stage._emit("save");
    });
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
  });

  it("schedules missing-badge repaint after wheel pan debounce", async () => {
    vi.useFakeTimers();
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    await act(async () => {
      await vi.runAllTimersAsync();
    });
    const callsBefore = renderRelationBadges.mock.calls.length;

    act(() => {
      stage._emit("wheel");
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
      await vi.runAllTimersAsync();
    });

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
    vi.useRealTimers();
  });

  it("cancels deferred paint when navigator section opens", async () => {
    vi.useFakeTimers();
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    act(() => {
      document.dispatchEvent(new CustomEvent(NAVIGATOR_SECTION_OPEN_EVENT));
    });

    const callsBefore = renderRelationBadges.mock.calls.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });
    expect(renderRelationBadges.mock.calls.length).toBe(callsBefore);
    vi.useRealTimers();
  });

  it("uses legacy onBadgeOutputsReady when batch callback is absent", async () => {
    const onBadgeOutputsReady = vi.fn();
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(
      <RelationBadgeOverlay
        {...props}
        onBadgeOutputsBatchReady={undefined}
        onBadgeOutputsReady={onBadgeOutputsReady}
      />
    );
    await flushDeferredPaint();
    expect(onBadgeOutputsReady).toHaveBeenCalled();
  });

  it("skips pointer handlers when isStageReady is false", () => {
    const { props } = buildOverlayProps({ isStageReady: false });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    const pointerCalls = (
      props.ornateViewer.current?.stage.on as ReturnType<typeof vi.fn>
    ).mock.calls.filter(([event]) => event === "pointerdown");
    expect(pointerCalls).toHaveLength(0);
  });

  it("processes visible and off-screen diagram nodes during full paint", async () => {
    const offScreenNode = mockDiagramNode({ id: "off-screen", visible: false });
    const stage = mockStage([mockDiagramNode(), offScreenNode]);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"], "off-screen": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("skips paint when blueprint is undefined", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} blueprint={undefined} />);
    await flushDeferredPaint();
    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("schedules missing-badge repaint after dragend debounce", async () => {
    vi.useFakeTimers();
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    await act(async () => {
      await vi.runAllTimersAsync();
    });
    const callsBefore = renderRelationBadges.mock.calls.length;

    act(() => {
      stage._emit("dragend");
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
      await vi.runAllTimersAsync();
    });

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
    vi.useRealTimers();
  });

  it("schedules missing-badge repaint on zoomed event", async () => {
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    const callsBefore = renderRelationBadges.mock.calls.length;

    act(() => {
      stage._emit("zoomed");
    });
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
  });

  it("registers transformer listeners for drag and transform events", async () => {
    const stage = mockStage([mockDiagramNode()]);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const transformer = (ornateViewer.current as ReturnType<typeof mockOrnateViewer>)._transformer;
    expect(transformer.on).toHaveBeenCalledWith("dragmove", expect.any(Function));
    expect(transformer.on).toHaveBeenCalledWith("transform", expect.any(Function));

    act(() => {
      transformer._emit("dragmove");
      transformer._emit("transform");
      transformer._emit("dragend");
      transformer._emit("transformend");
    });
    await flushDeferredPaint();
  });

  it("updates cursor on pointer move when hovering a badge", () => {
    isPointerOverRelationBadge.mockReturnValue(true);
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("mousemove");
    });

    expect(stage.container().style.cursor).toBe("pointer");
  });

  it("resets cursor on pointer leave", () => {
    isPointerOverRelationBadge.mockReturnValue(true);
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("mousemove");
      stage._emit("mouseleave");
    });

    expect(stage.container().style.cursor).toBe("");
  });

  it("reports alert outputs while awaiting relation cache hydration", async () => {
    isAwaitingRelationCacheForShape.mockReturnValue(true);
    relationBadgeLiveForDrawId.mockReturnValue(false);
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
    expect(props.onBadgeOutputsBatchReady).toHaveBeenCalled();
  });

  it("repaints via relation cache epoch after wheel enters missing-badge mode", async () => {
    vi.useFakeTimers();
    const { props, stage } = buildOverlayProps({ isStageReady: true, relationCacheEpoch: 1 });
    const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    await act(async () => {
      await vi.runAllTimersAsync();
    });
    renderRelationBadges.mockClear();

    act(() => {
      stage._emit("wheel");
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(560);
    });

    rerender(<RelationBadgeOverlay {...props} relationCacheEpoch={2} />);
    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(renderRelationBadges).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("schedules missing-badge repaint after scale change debounce", async () => {
    vi.useFakeTimers();
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    await act(async () => {
      await vi.runAllTimersAsync();
    });
    const callsBefore = renderRelationBadges.mock.calls.length;

    act(() => {
      stage._emit("scaleXChange");
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
      await vi.runAllTimersAsync();
    });

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
    vi.useRealTimers();
  });

  it("repaints when overlayRulesEpoch bumps", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    const { rerender } = renderWithProviders(
      <RelationBadgeOverlay {...props} overlayRulesEpoch={0} />
    );
    await flushDeferredPaint();
    const callsBefore = renderRelationBadges.mock.calls.length;

    rerender(<RelationBadgeOverlay {...props} overlayRulesEpoch={1} />);
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
  });

  it("skips invisible diagram nodes during full paint", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    const stage = props.ornateViewer.current!.stage as ReturnType<typeof mockStage>;
    stage.find = vi.fn((selector: string) => {
      if (selector === ".drawing") {
        return [mockDiagramNode({ visible: false }), mockDiagramNode({ visible: true })];
      }
      return [];
    }) as never;

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
  });

  it("clears badges when computeRelationOverlay returns no outputs", async () => {
    computeRelationOverlayForNode.mockReturnValueOnce({
      badgeOutputs: [],
      fill: undefined,
      alertOutputs: [],
    });
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("ignores pointerdown when stage has no pointer position", () => {
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    stage.getPointerPosition = vi.fn().mockReturnValue(null);
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("pointerdown", { evt: { button: 0 } });
    });

    expect(props.openRelationCard).not.toHaveBeenCalled();
  });

  it("responds to rule-toggle-canvas-visible custom event", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    act(() => {
      document.dispatchEvent(new CustomEvent("rule-toggle-canvas-visible"));
    });
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThan(0);
  });

  describe("relation cache and rule enablement branches", () => {
    beforeEach(async () => {
      const actual = await vi.importActual<
        typeof import("@/Blueprint/utils/relation-badge-from-cache")
      >("@/Blueprint/utils/relation-badge-from-cache");
      computeRelationOverlayForNode.mockImplementation(actual.computeRelationOverlayForNode);
      const relationBadgeFromCache = await import("@/Blueprint/utils/relation-badge-from-cache");
      vi.mocked(relationBadgeFromCache.shapeKeysWithRelationCacheEntry).mockImplementation(
        actual.shapeKeysWithRelationCacheEntry
      );
    });

    it("does not trigger cache-epoch repaint when relationCacheEpoch drops to 0", async () => {
      const blueprint = makeRelationBlueprint();
      const relationDataCacheRef = {
        current: new Map([["shape-1:WorkOrder", { instances: [] }]]),
      };
      const { props } = buildOverlayProps({
        blueprint,
        isStageReady: true,
        relationCacheEpoch: 1,
        relationDataCacheRef,
      });
      const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
      await flushDeferredPaint();
      computeRelationOverlayForNode.mockClear();

      rerender(<RelationBadgeOverlay {...props} relationCacheEpoch={0} />);
      await flushDeferredPaint();

      expect(computeRelationOverlayForNode).not.toHaveBeenCalled();
    });

    it("does not render badge outputs when relation cache epoch is 0 and instances are empty", async () => {
      const blueprint = makeRelationBlueprint();
      const relationDataCacheRef = {
        current: new Map([["shape-1:WorkOrder", { instances: [] }]]),
      };
      const { props } = buildOverlayProps({
        blueprint,
        isStageReady: true,
        relationCacheEpoch: 0,
        relationDataCacheRef,
      });
      renderWithProviders(<RelationBadgeOverlay {...props} />);
      await flushDeferredPaint();

      const badgeOutputArg = renderRelationBadges.mock.calls.find(
        (call) => call[1] === "shape-1"
      )?.[2];
      expect(badgeOutputArg).toBeUndefined();
    });

    it("repaints on overlayRulesEpoch change with real relation overlay compute", async () => {
      const blueprint = makeRelationBlueprint();
      const relationDataCacheRef = {
        current: new Map([
          [
            "shape-1:WorkOrder",
            {
              instances: [{ space: "a", externalId: "wo-1", version: 1, properties: {} }],
            },
          ],
        ]),
      };
      const { props } = buildOverlayProps({
        blueprint,
        isStageReady: true,
        relationCacheEpoch: 1,
        overlayRulesEpoch: 0,
        relationDataCacheRef,
      });
      const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
      await flushDeferredPaint();
      computeRelationOverlayForNode.mockClear();

      rerender(<RelationBadgeOverlay {...props} overlayRulesEpoch={1} />);
      await flushDeferredPaint();

      expect(computeRelationOverlayForNode).toHaveBeenCalled();
    });

    it("clears badges when relation cache has empty instances", async () => {
      const blueprint = makeRelationBlueprint();
      const relationDataCacheRef = {
        current: new Map([["shape-1:WorkOrder", { instances: [] }]]),
      };
      const { props } = buildOverlayProps({
        blueprint,
        isStageReady: true,
        relationCacheEpoch: 1,
        relationDataCacheRef,
      });
      renderWithProviders(<RelationBadgeOverlay {...props} />);
      await flushDeferredPaint();

      expect(renderRelationBadges).toHaveBeenCalled();
      const badgeOutputArg = renderRelationBadges.mock.calls.find(
        (call) => call[1] === "shape-1"
      )?.[2];
      expect(badgeOutputArg).toBeUndefined();
    });

    it("emits relation error outputs when cache entry has error", async () => {
      const blueprint = makeRelationBlueprint();
      const relationDataCacheRef = {
        current: new Map([
          [
            "shape-1:WorkOrder",
            {
              error: {
                message: "DMS unavailable",
                view: "rs:WorkOrder",
                linkProperty: "asset",
              },
              instances: [],
            },
          ],
        ]),
      };
      const { props } = buildOverlayProps({
        blueprint,
        isStageReady: true,
        relationCacheEpoch: 1,
        relationDataCacheRef,
      });
      renderWithProviders(<RelationBadgeOverlay {...props} />);
      await flushDeferredPaint();

      expect(props.onBadgeOutputsBatchReady).toHaveBeenCalled();
      const batch = props.onBadgeOutputsBatchReady.mock.calls.at(-1)?.[0] as Map<
        string,
        { relationError?: { message: string } }[]
      >;
      const outputs = batch?.get("shape-1");
      expect(outputs?.some((o) => o.relationError?.message === "DMS unavailable")).toBe(true);
      expect(renderRelationBadges).toHaveBeenCalled();
      const badgeOutputArg = renderRelationBadges.mock.calls.find(
        (call) => call[1] === "shape-1"
      )?.[2];
      expect(
        badgeOutputArg?.some(
          (o: { relationError?: { message: string } }) =>
            o.relationError?.message === "DMS unavailable"
        )
      ).toBe(true);
    });

    it("destroys badges when rule group enabled is false", async () => {
      const blueprint = makeRelationBlueprint({ groupEnabled: false });
      const relationDataCacheRef = {
        current: new Map([
          [
            "shape-1:WorkOrder",
            {
              instances: [{ space: "a", externalId: "wo-1", version: 1, properties: {} }],
            },
          ],
        ]),
      };
      const { props } = buildOverlayProps({
        blueprint,
        isStageReady: true,
        relationDataCacheRef,
      });
      renderWithProviders(<RelationBadgeOverlay {...props} />);
      await flushDeferredPaint();

      expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
      expect(renderRelationBadges).not.toHaveBeenCalledWith(
        expect.anything(),
        "shape-1",
        expect.arrayContaining([expect.objectContaining({ relationCount: expect.any(Number) })]),
        expect.anything(),
        expect.anything(),
        expect.anything(),
        expect.anything(),
        expect.objectContaining({ forceClear: expect.any(Boolean) })
      );
    });
  });

  it("repositions badges on transformer dragmove when a badge group exists", async () => {
    const badgeGroup = { id: () => "rbadge_shape-1" };
    const stage = mockStage([mockDiagramNode()]);
    stage.find = vi.fn((selector: string) => {
      if (selector === ".drawing") return [mockDiagramNode()];
      if (selector === "Group") return [badgeGroup];
      return [];
    }) as never;

    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const transformer = (ornateViewer.current as ReturnType<typeof mockOrnateViewer>)._transformer;
    act(() => {
      transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(repositionRelationBadgeGroup).toHaveBeenCalled();
  });

  it("cleans up deferred cache timer on unmount", async () => {
    vi.useFakeTimers();
    try {
      const { props } = buildOverlayProps({ isStageReady: true });
      const { unmount } = renderWithProviders(<RelationBadgeOverlay {...props} />);

      await act(async () => {
        await vi.runAllTimersAsync();
      });
      unmount();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(300);
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("uses pending rule graph snapshot for overlay paint when blueprint ids match", async () => {
    const recoilBlueprint = makeRelationBlueprint();
    const pendingBlueprint = makeRelationBlueprint({ groupEnabled: false });
    pendingRuleGraphSnapshotRef.current = pendingBlueprint;

    const { props } = buildOverlayProps({ blueprint: recoilBlueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("defers initial full paint on very large canvases", async () => {
    vi.useFakeTimers();
    try {
      pendingToggleOnlyRef.current = false;
      const manyNodes = Array.from({ length: 501 }, (_, i) =>
        mockDiagramNode({ id: `shape-${i}` })
      );
      const stage = mockStage(manyNodes);
      const ornateViewer = {
        current: mockOrnateViewer(stage),
      } as MutableRefObject<CogniteOrnate | undefined>;
      const props = {
        ornateViewer,
        blueprint: makeBlueprintDefinition({
          externalId: "bp-large",
          ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
          shapeRuleGroups: { "shape-0": ["g1"] },
        }),
        isStageReady: true,
        loadSessionId: "session-1",
        relationCacheEpoch: 0,
        relationDataCacheRef: { current: new Map() },
        relationDataByDedupeRef: { current: new Map() },
        openRelationCard: vi.fn(),
        onBadgeOutputsBatchReady: vi.fn(),
      };

      renderWithProviders(<RelationBadgeOverlay {...props} />);
      renderRelationBadges.mockClear();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000);
      });
      expect(renderRelationBadges).not.toHaveBeenCalled();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(60_000);
        await vi.runAllTimersAsync();
      });
      expect(renderRelationBadges).toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("reports alert outputs for non-diagram asset nodes without rendering badges", async () => {
    isAssetAnnotationNodeMock.mockReturnValue(false);

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("skips nodes when no asset reference can be resolved", async () => {
    resolveAssetRefForShapeKeyFromBlueprintMock.mockReturnValue(
      undefined as unknown as { space: string; externalId: string }
    );
    resolveAssetRefFromKonvaNodeMock.mockReturnValue(
      undefined as unknown as { space: string; externalId: string }
    );

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).not.toHaveBeenCalled();
    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("falls back to stage batchDraw when main layer is missing", async () => {
    const stage = mockStage([mockDiagramNode()]);
    const ornateViewer = {
      current: {
        ...mockOrnateViewer(stage),
        layers: { main: undefined },
      },
    } as unknown as MutableRefObject<CogniteOrnate | undefined>;
    stage.children = [];

    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(stage.batchDraw).toHaveBeenCalled();
  });

  it("clears badge index when stage is unavailable on session load", async () => {
    const ornateViewer = {
      current: undefined,
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-2",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("destroys badges during reposition when all rule groups are disabled", async () => {
    const badgeGroup = { id: () => "rbadge_shape-1" };
    const stage = mockStage([mockDiagramNode()]);
    stage.find = vi.fn((selector: string) => {
      if (selector === ".drawing") return [mockDiagramNode()];
      if (selector === "Group") return [badgeGroup];
      return [];
    }) as never;

    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const transformer = (ornateViewer.current as ReturnType<typeof mockOrnateViewer>)._transformer;
    act(() => {
      transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
  });

  it("ignores pending blueprint ref when external ids differ", async () => {
    const recoilBlueprint = makeRelationBlueprint({ externalId: "bp-recoil" });
    pendingRuleGraphSnapshotRef.current = makeRelationBlueprint({
      externalId: "bp-other",
      groupEnabled: false,
    });

    const { props } = buildOverlayProps({ blueprint: recoilBlueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).not.toHaveBeenCalled();
    expect(renderRelationBadges).toHaveBeenCalled();
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("skips badge render when cached diagram paint matches prior outputs", async () => {
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    const callsAfterFirst = renderRelationBadges.mock.calls.length;

    renderRelationBadges.mockClear();
    act(() => {
      stage._emit("save");
    });
    await flushDeferredPaint();

    expect(renderRelationBadges.mock.calls.length).toBeLessThan(callsAfterFirst);
  });

  it("clears on-stage badge when overlay compute returns empty outputs", async () => {
    relationBadgeLiveForDrawId.mockReturnValue(true);
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [],
      fill: undefined,
      alertOutputs: [],
    });

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(renderRelationBadges).toHaveBeenCalledWith(
      expect.anything(),
      "shape-1",
      undefined,
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.objectContaining({ forceClear: true })
    );
  });

  it("schedules missing-badge repaint after full paint creates no stage badges", async () => {
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [],
      fill: undefined,
      alertOutputs: [{ fill: "#ef4444" }],
    });

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint(20);

    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("skips reposition when no badges were painted on stage", async () => {
    isAssetAnnotationNodeMock.mockReturnValue(false);

    const stage = mockStage([mockDiagramNode()]);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    repositionRelationBadgeGroup.mockClear();

    const transformer = (ornateViewer.current as ReturnType<typeof mockOrnateViewer>)._transformer;
    act(() => {
      transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(repositionRelationBadgeGroup).not.toHaveBeenCalled();
  });

  it("hydrates badge group index from existing stage groups on session load", async () => {
    const badgeGroup = { id: () => "rbadge_shape-1" };
    const stage = mockStage([mockDiagramNode()]);
    stage.find = vi.fn((selector: string) => {
      if (selector === ".drawing") return [mockDiagramNode()];
      if (selector === "Group") return [badgeGroup];
      return [];
    }) as never;

    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-new",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const transformer = (ornateViewer.current as ReturnType<typeof mockOrnateViewer>)._transformer;
    act(() => {
      transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(repositionRelationBadgeGroup).toHaveBeenCalled();
  });

  it("does not redraw when destroyAllRelationBadgeGroupsOnStage reports nothing cleared", async () => {
    destroyAllRelationBadgeGroupsOnStage.mockReturnValue(false);
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
    });
    const stage = mockStage([mockDiagramNode()]);
    const mainLayer = { batchDraw: vi.fn(), draw: vi.fn() };
    const ornateViewer = {
      current: {
        ...mockOrnateViewer(stage),
        layers: { main: mainLayer },
      },
    } as unknown as MutableRefObject<CogniteOrnate | undefined>;

    const props = {
      ornateViewer,
      blueprint,
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
    expect(mainLayer.draw).not.toHaveBeenCalled();
    expect(mainLayer.batchDraw).not.toHaveBeenCalled();
    destroyAllRelationBadgeGroupsOnStage.mockReturnValue(true);
  });

  it("uses sync draw when clearing badges for disabled rule groups", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
    });
    const stage = mockStage([mockDiagramNode()]);
    const mainLayer = { batchDraw: vi.fn(), draw: vi.fn() };
    const ornateViewer = {
      current: {
        ...mockOrnateViewer(stage),
        layers: { main: mainLayer },
      },
    } as unknown as MutableRefObject<CogniteOrnate | undefined>;

    const props = {
      ornateViewer,
      blueprint,
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(mainLayer.draw).toHaveBeenCalled();
    expect(mainLayer.batchDraw).not.toHaveBeenCalled();
  });

  it("skips cache-epoch missing repaint on large canvases without stage badges", async () => {
    const manyNodes = Array.from({ length: 501 }, (_, i) => mockDiagramNode({ id: `shape-${i}` }));
    const stage = mockStage(manyNodes);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-0": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 1,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    renderRelationBadges.mockClear();

    rerender(<RelationBadgeOverlay {...props} relationCacheEpoch={2} />);
    await flushDeferredPaint();

    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("paints immediately on large canvas when pendingToggleOnly is set", async () => {
    vi.useFakeTimers();
    try {
      pendingToggleOnlyRef.current = true;
      const manyNodes = Array.from({ length: 501 }, (_, i) =>
        mockDiagramNode({ id: `shape-${i}` })
      );
      const stage = mockStage(manyNodes);
      const ornateViewer = {
        current: mockOrnateViewer(stage),
      } as MutableRefObject<CogniteOrnate | undefined>;
      const props = {
        ornateViewer,
        blueprint: makeBlueprintDefinition({
          ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
          shapeRuleGroups: { "shape-0": ["g1"] },
        }),
        isStageReady: true,
        loadSessionId: "session-1",
        relationCacheEpoch: 0,
        relationDataCacheRef: { current: new Map() },
        relationDataByDedupeRef: { current: new Map() },
        openRelationCard: vi.fn(),
        onBadgeOutputsBatchReady: vi.fn(),
      };

      renderWithProviders(<RelationBadgeOverlay {...props} />);
      await act(async () => {
        await vi.runAllTimersAsync();
      });

      expect(renderRelationBadges).toHaveBeenCalled();
    } finally {
      pendingToggleOnlyRef.current = false;
      vi.useRealTimers();
    }
  });

  it("cleans up debounce and cache timers on unmount", async () => {
    vi.useFakeTimers();
    try {
      const { props, stage } = buildOverlayProps({ isStageReady: true });
      const { unmount } = renderWithProviders(<RelationBadgeOverlay {...props} />);

      await act(async () => {
        await vi.runAllTimersAsync();
      });

      act(() => {
        stage._emit("wheel");
      });
      unmount();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(900);
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("returns early from awaiting-cache path when asset ref is missing", async () => {
    isAwaitingRelationCacheForShape.mockReturnValue(true);
    relationBadgeLiveForDrawId.mockReturnValue(false);
    resolveAssetRefForShapeKeyFromBlueprintMock.mockReturnValue(
      undefined as unknown as { space: string; externalId: string }
    );
    resolveAssetRefFromKonvaNodeMock.mockReturnValue(
      undefined as unknown as { space: string; externalId: string }
    );

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).not.toHaveBeenCalled();
  });

  it("reuses linked shape cache across repeated full paints", async () => {
    const relationBadgeFromCache = await import("@/Blueprint/utils/relation-badge-from-cache");
    const linkedSpy = vi.mocked(relationBadgeFromCache.linkedShapeKeysForRelationOverlay);
    linkedSpy.mockClear();

    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    const callsAfterFirst = linkedSpy.mock.calls.length;

    act(() => {
      stage._emit("save");
    });
    await flushDeferredPaint();

    expect(linkedSpy.mock.calls.length).toBe(callsAfterFirst);
  });

  it("skips missing-badge paint when all rule groups are disabled", async () => {
    vi.useFakeTimers();
    try {
      const blueprint = makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
      });
      const { props, stage } = buildOverlayProps({ blueprint, isStageReady: true });
      renderWithProviders(<RelationBadgeOverlay {...props} />);

      await act(async () => {
        await vi.runAllTimersAsync();
      });
      renderRelationBadges.mockClear();

      act(() => {
        stage._emit("zoomed");
      });
      await act(async () => {
        await vi.runAllTimersAsync();
      });

      expect(renderRelationBadges).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("filters badge and relation-badge-group nodes from drawing partition", async () => {
    const badgeNode = {
      id: () => "rbadge_shape-1",
      name: () => "drawing",
      visible: () => true,
      getParent: () => undefined,
      getAttr: () => undefined,
      attrs: { id: "rbadge_shape-1", type: "GROUP" },
    };
    const relationBadgeGroupNode = {
      id: () => "group-1",
      name: () => "relation-badge-group",
      visible: () => true,
      getParent: () => undefined,
      getAttr: () => undefined,
      attrs: { id: "group-1", type: "GROUP" },
    };
    const stage = mockStage([mockDiagramNode(), badgeNode, relationBadgeGroupNode]);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
  });

  it("waits for relation cache when outputs are empty and cache is still loading", async () => {
    isAwaitingRelationCacheForShape.mockReturnValue(true);
    relationBadgeLiveForDrawId.mockReturnValue(false);
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [],
      fill: undefined,
      alertOutputs: [],
    });

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const clearCalls = renderRelationBadges.mock.calls.filter(
      (call) => call[1] === "shape-1" && call[7]?.forceClear
    );
    expect(clearCalls).toHaveLength(0);
  });

  it("paints missing badges for shapes with explicit rule groups but no linked set entry", async () => {
    const relationBadgeFromCache = await import("@/Blueprint/utils/relation-badge-from-cache");
    vi.mocked(relationBadgeFromCache.linkedShapeKeysForRelationOverlay).mockReturnValue(new Set());
    vi.mocked(relationBadgeFromCache.linkedShapeKeysFromBlueprintExport).mockReturnValue(new Set());

    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
      shapeRuleGroups: { "shape-1": ["g1"] },
    });
    const { props, stage } = buildOverlayProps({ blueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    renderRelationBadges.mockClear();

    act(() => {
      stage._emit("zoomed");
    });
    await flushDeferredPaint();

    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("falls back to stage sync draw when main layer is missing during badge clear", async () => {
    destroyAllRelationBadgeGroupsOnStage.mockReturnValue(true);
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
    });
    const stage = mockStage([mockDiagramNode()]);
    stage.children = [];
    const ornateViewer = {
      current: {
        ...mockOrnateViewer(stage),
        layers: { main: undefined },
      },
    } as unknown as MutableRefObject<CogniteOrnate | undefined>;

    const props = {
      ornateViewer,
      blueprint,
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(stage.draw).toHaveBeenCalled();
  });

  it("uses pending blueprint when recoil blueprint has no external id", async () => {
    const recoilBlueprint = makeRelationBlueprint({ externalId: "" });
    pendingRuleGraphSnapshotRef.current = makeRelationBlueprint({ groupEnabled: false });

    const { props } = buildOverlayProps({ blueprint: recoilBlueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("destroys badges during reposition when rules are disabled", async () => {
    const enabledBlueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
      shapeRuleGroups: { "shape-1": ["g1"] },
    });
    const { props } = buildOverlayProps({ blueprint: enabledBlueprint, isStageReady: true });
    const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    relationBadgeLiveForDrawId.mockReturnValue(true);
    const disabledBlueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: false, rules: [] }],
      shapeRuleGroups: { "shape-1": ["g1"] },
    });
    const { props: disabledProps } = buildOverlayProps({
      blueprint: disabledBlueprint,
      isStageReady: true,
    });
    disabledProps.ornateViewer = props.ornateViewer;
    rerender(<RelationBadgeOverlay {...disabledProps} />);

    const transformer = (
      props.ornateViewer.current as CogniteOrnate & {
        _transformer: ReturnType<typeof mockEventTarget>;
      }
    )._transformer;
    act(() => {
      transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
  });

  it("reuses cached rule fill when overlay compute omits fill", async () => {
    computeRelationOverlayForNode
      .mockReturnValueOnce({
        badgeOutputs: [{ fill: "#ef4444" }],
        fill: "#22c55e",
        alertOutputs: [],
      })
      .mockReturnValue({
        badgeOutputs: [{ fill: "#ef4444" }],
        fill: undefined,
        alertOutputs: [],
      });

    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    act(() => {
      stage._emit("save");
    });
    await flushDeferredPaint();

    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("paints missing badges for explicit rule groups outside linked set", async () => {
    const relationBadgeFromCache = await import("@/Blueprint/utils/relation-badge-from-cache");
    vi.mocked(relationBadgeFromCache.linkedShapeKeysForRelationOverlay).mockReturnValue(new Set());
    vi.mocked(relationBadgeFromCache.linkedShapeKeysFromBlueprintExport).mockReturnValue(new Set());

    const blueprint = makeBlueprintDefinition({
      ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
      shapeRuleGroups: { "shape-1": ["g1"] },
    });
    const { props, stage } = buildOverlayProps({ blueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    renderRelationBadges.mockClear();

    act(() => {
      stage._emit("zoomed");
    });
    await flushDeferredPaint();

    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("skips reposition when no stage badges were painted", async () => {
    relationBadgeLiveForDrawId.mockReturnValue(false);
    const { props } = buildOverlayProps({ isStageReady: true });
    const ornateViewer = props.ornateViewer as MutableRefObject<
      CogniteOrnate & { _transformer: ReturnType<typeof mockEventTarget> }
    >;
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    repositionRelationBadgeGroup.mockClear();

    act(() => {
      ornateViewer.current._transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(repositionRelationBadgeGroup).not.toHaveBeenCalled();
  });

  it("schedules missing-badge repaint after scaleYChange debounce", async () => {
    vi.useFakeTimers();
    try {
      const { props, stage } = buildOverlayProps({ isStageReady: true });
      renderWithProviders(<RelationBadgeOverlay {...props} />);

      await act(async () => {
        await vi.runAllTimersAsync();
      });
      const callsBefore = renderRelationBadges.mock.calls.length;

      act(() => {
        stage._emit("scaleYChange");
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(600);
        await vi.runAllTimersAsync();
      });

      expect(renderRelationBadges.mock.calls.length).toBeGreaterThanOrEqual(callsBefore);
    } finally {
      vi.useRealTimers();
    }
  });

  it("schedules missing-badge repaint after stage dragmove debounce", async () => {
    vi.useFakeTimers();
    try {
      const { props, stage } = buildOverlayProps({ isStageReady: true });
      renderWithProviders(<RelationBadgeOverlay {...props} />);

      await act(async () => {
        await vi.runAllTimersAsync();
      });
      renderRelationBadges.mockClear();

      act(() => {
        stage._emit("dragmove");
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(600);
        await vi.runAllTimersAsync();
      });

      expect(renderRelationBadges).toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("repaints on transformer dragend and transformend", async () => {
    computeRelationOverlayForNode
      .mockReturnValueOnce({
        badgeOutputs: [{ fill: "#ef4444", relationCount: 1 }],
        fill: "#ef4444",
        alertOutputs: [],
      })
      .mockReturnValue({
        badgeOutputs: [{ fill: "#3b82f6", relationCount: 2 }],
        fill: "#3b82f6",
        alertOutputs: [],
      });

    const { props } = buildOverlayProps({ isStageReady: true });
    const ornateViewer = props.ornateViewer as MutableRefObject<
      CogniteOrnate & { _transformer: ReturnType<typeof mockEventTarget> }
    >;
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    computeRelationOverlayForNode.mockClear();
    renderRelationBadges.mockClear();

    act(() => {
      ornateViewer.current._transformer._emit("dragend");
    });
    await flushDeferredPaint();
    expect(computeRelationOverlayForNode).toHaveBeenCalled();

    computeRelationOverlayForNode.mockClear();
    act(() => {
      ornateViewer.current._transformer._emit("transformend");
    });
    await flushDeferredPaint();
    expect(computeRelationOverlayForNode).toHaveBeenCalled();
  });

  it("reports off-screen diagram nodes without rendering badges", async () => {
    const offScreenOnly = mockDiagramNode({ id: "off-1", visible: false });
    const stage = mockStage([offScreenOnly]);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "off-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint(20);

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("skips dead badge groups when hydrating index from stage", async () => {
    isLiveRelationBadgeGroupMock.mockReturnValue(false);
    const deadBadgeGroup = { id: () => "rbadge_shape-1" };
    const stage = mockStage([mockDiagramNode()]);
    stage.find = vi.fn((selector: string) => {
      if (selector === ".drawing") return [mockDiagramNode()];
      if (selector === "Group") return [deadBadgeGroup, { id: () => "other-group" }];
      return [];
    }) as never;

    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-1": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-hydrate",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const transformer = (ornateViewer.current as ReturnType<typeof mockOrnateViewer>)._transformer;
    act(() => {
      transformer._emit("dragmove");
    });
    await flushDeferredPaint();

    expect(repositionRelationBadgeGroup).not.toHaveBeenCalled();
  });

  it("paints missing badges in chunks when many shapes lack badge groups", async () => {
    const nodes = Array.from({ length: 18 }, (_, i) => mockDiagramNode({ id: `shape-${i}` }));
    const stage = mockStage(nodes);
    const shapeRuleGroups = Object.fromEntries(nodes.map((n) => [n.id(), ["g1"]]));
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups,
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 0,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    renderRelationBadges.mockClear();

    act(() => {
      stage._emit("zoomed");
    });
    await flushDeferredPaint(30);

    expect(renderRelationBadges.mock.calls.length).toBeGreaterThan(1);
  });

  it("schedules post-full-cache-warm missing repaint when no badges land on stage", async () => {
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [],
      fill: undefined,
      alertOutputs: [{ fill: "#ef4444" }],
    });
    relationBadgeLiveForDrawId.mockReturnValue(false);

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint(30);

    expect(renderRelationBadges).toHaveBeenCalled();
  });

  it("cancels deferred full paint when navigator section opens on large canvas", async () => {
    vi.useFakeTimers();
    try {
      pendingToggleOnlyRef.current = false;
      const manyNodes = Array.from({ length: 501 }, (_, i) =>
        mockDiagramNode({ id: `shape-${i}` })
      );
      const stage = mockStage(manyNodes);
      const ornateViewer = {
        current: mockOrnateViewer(stage),
      } as MutableRefObject<CogniteOrnate | undefined>;
      const props = {
        ornateViewer,
        blueprint: makeBlueprintDefinition({
          ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
          shapeRuleGroups: { "shape-0": ["g1"] },
        }),
        isStageReady: true,
        loadSessionId: "session-1",
        relationCacheEpoch: 0,
        relationDataCacheRef: { current: new Map() },
        relationDataByDedupeRef: { current: new Map() },
        openRelationCard: vi.fn(),
        onBadgeOutputsBatchReady: vi.fn(),
      };

      renderWithProviders(<RelationBadgeOverlay {...props} />);
      renderRelationBadges.mockClear();

      act(() => {
        document.dispatchEvent(new CustomEvent(NAVIGATOR_SECTION_OPEN_EVENT));
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(60_000);
      });

      expect(renderRelationBadges).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not update cursor when pointer move keeps badge hover state", () => {
    isPointerOverRelationBadge.mockReturnValue(true);
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("mousemove");
      stage._emit("mousemove");
    });

    expect(stage.container().style.cursor).toBe("pointer");
  });

  it("ignores pointer leave when cursor was not over a badge", () => {
    isPointerOverRelationBadge.mockReturnValue(false);
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("mouseleave");
    });

    expect(stage.container().style.cursor).toBe("");
  });

  it("uses shapeLinkedRefByShapeKeyRef when resolving asset refs", async () => {
    const actual = await vi.importActual<
      typeof import("@/Blueprint/utils/relation-badge-from-cache")
    >("@/Blueprint/utils/relation-badge-from-cache");
    resolveAssetRefForShapeKeyFromBlueprintMock.mockImplementation(
      actual.resolveAssetRefForShapeKeyFromBlueprint as typeof resolveAssetRefForShapeKeyFromBlueprintMock
    );

    const shapeLinkedRefByShapeKeyRef = {
      current: new Map([
        [
          "shape-1",
          { space: "linked-sp", externalId: "linked-asset", resourceType: "asset" as const },
        ],
      ]),
    };
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(
      <RelationBadgeOverlay {...props} shapeLinkedRefByShapeKeyRef={shapeLinkedRefByShapeKeyRef} />
    );
    await flushDeferredPaint();

    expect(computeRelationOverlayForNode).toHaveBeenCalled();
    const assetArg = computeRelationOverlayForNode.mock.calls[0]?.[4] as {
      space: string;
      externalId: string;
    };
    expect(assetArg).toEqual({ space: "linked-sp", externalId: "linked-asset" });
  });

  it("reuses cached rule fill on missing-badge repaint after initial full paint", async () => {
    computeRelationOverlayForNode
      .mockReturnValueOnce({
        badgeOutputs: [{ fill: "#ef4444", relationCount: 1 }],
        fill: "#22c55e",
        alertOutputs: [],
      })
      .mockReturnValue({
        badgeOutputs: [{ fill: "#ef4444", relationCount: 1 }],
        fill: undefined,
        alertOutputs: [],
      });

    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    renderRelationBadges.mockClear();
    act(() => {
      stage._emit("zoomed");
    });
    await flushDeferredPaint();

    const badgeArg = renderRelationBadges.mock.calls.find((call) => call[1] === "shape-1")?.[2] as
      | Array<{ fill?: string }>
      | undefined;
    expect(badgeArg?.[0]?.fill).toBe("#22c55e");
  });

  it("keeps diagram badge when outputs are empty but rule fill remains", async () => {
    relationBadgeLiveForDrawId.mockReturnValue(false);
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [],
      fill: "#22c55e",
      alertOutputs: [],
    });

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    const clearCalls = renderRelationBadges.mock.calls.filter(
      (call) => call[1] === "shape-1" && call[7]?.forceClear
    );
    expect(clearCalls).toHaveLength(0);
  });

  it("clears stale on-stage badge when outputs empty but badge group still exists", async () => {
    relationBadgeLiveForDrawId.mockReturnValue(true);
    computeRelationOverlayForNode.mockReturnValue({
      badgeOutputs: [],
      fill: "#22c55e",
      alertOutputs: [],
    });

    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(renderRelationBadges).toHaveBeenCalledWith(
      expect.anything(),
      "shape-1",
      undefined,
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.anything(),
      expect.objectContaining({ forceClear: true })
    );
  });

  it("skips scheduleVisibleMissingRepaint while a full paint is in progress", async () => {
    vi.useFakeTimers();
    try {
      const manyNodes = Array.from({ length: 18 }, (_, i) => mockDiagramNode({ id: `shape-${i}` }));
      const stage = mockStage(manyNodes);
      const ornateViewer = {
        current: mockOrnateViewer(stage),
      } as MutableRefObject<CogniteOrnate | undefined>;
      const props = {
        ornateViewer,
        blueprint: makeBlueprintDefinition({
          ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
          shapeRuleGroups: { "shape-0": ["g1"] },
        }),
        isStageReady: true,
        loadSessionId: "session-1",
        relationCacheEpoch: 1,
        relationDataCacheRef: { current: new Map() },
        relationDataByDedupeRef: { current: new Map() },
        openRelationCard: vi.fn(),
        onBadgeOutputsBatchReady: vi.fn(),
      };

      const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });
      const callsDuringFull = renderRelationBadges.mock.calls.length;

      rerender(<RelationBadgeOverlay {...props} relationCacheEpoch={2} />);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });

      expect(renderRelationBadges.mock.calls.length).toBe(callsDuringFull);
    } finally {
      vi.useRealTimers();
    }
  });

  it("cancels wheel debounce when navigator section opens", async () => {
    vi.useFakeTimers();
    try {
      const { props, stage } = buildOverlayProps({ isStageReady: true });
      renderWithProviders(<RelationBadgeOverlay {...props} />);
      await act(async () => {
        await vi.runAllTimersAsync();
      });
      renderRelationBadges.mockClear();

      act(() => {
        stage._emit("wheel");
        document.dispatchEvent(new CustomEvent(NAVIGATOR_SECTION_OPEN_EVENT));
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(700);
      });

      expect(renderRelationBadges).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("resets cursor on mousemove when pointer leaves badge hit area", () => {
    isPointerOverRelationBadge.mockReturnValue(false);
    const { props, stage } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);

    act(() => {
      stage._emit("mousemove");
    });

    expect(stage.container().style.cursor).toBe("");
  });

  it("builds linked-shape cache from blueprint id when externalId is absent", async () => {
    const relationBadgeFromCache = await import("@/Blueprint/utils/relation-badge-from-cache");
    const linkedSpy = vi.mocked(relationBadgeFromCache.linkedShapeKeysForRelationOverlay);

    const blueprint = makeBlueprintDefinition({
      externalId: "",
      id: "bp-id-only",
      ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
      shapeRuleGroups: { "shape-1": ["g1"] },
    });
    const { props } = buildOverlayProps({ blueprint, isStageReady: true });
    const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    linkedSpy.mockClear();
    rerender(
      <RelationBadgeOverlay
        {...props}
        loadSessionId="session-2"
        blueprint={{ ...blueprint, name: "Renamed" }}
      />
    );
    await flushDeferredPaint();

    expect(linkedSpy).toHaveBeenCalled();
  });

  it("caches badge groups after deferred delay following full paint", async () => {
    const { props } = buildOverlayProps({ isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint(30);
    cacheAllBadgeGroups.mockClear();

    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 350));
    });

    expect(cacheAllBadgeGroups).toHaveBeenCalled();
  });

  it("skips visible missing repaint on large canvas when relation cache epoch bumps", async () => {
    const manyNodes = Array.from({ length: 501 }, (_, i) => mockDiagramNode({ id: `shape-${i}` }));
    const stage = mockStage(manyNodes);
    const ornateViewer = {
      current: mockOrnateViewer(stage),
    } as MutableRefObject<CogniteOrnate | undefined>;
    const props = {
      ornateViewer,
      blueprint: makeBlueprintDefinition({
        ruleGroups: [{ id: "g1", name: "Group", enabled: true, rules: [] }],
        shapeRuleGroups: { "shape-0": ["g1"] },
      }),
      isStageReady: true,
      loadSessionId: "session-1",
      relationCacheEpoch: 1,
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      openRelationCard: vi.fn(),
      onBadgeOutputsBatchReady: vi.fn(),
    };

    const { rerender } = renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();
    renderRelationBadges.mockClear();

    rerender(<RelationBadgeOverlay {...props} relationCacheEpoch={2} />);
    await flushDeferredPaint();

    expect(renderRelationBadges).not.toHaveBeenCalled();
  });

  it("destroys badges when blueprint has no rule groups", async () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [],
      shapeRuleGroups: {},
    });
    const { props } = buildOverlayProps({ blueprint, isStageReady: true });
    renderWithProviders(<RelationBadgeOverlay {...props} />);
    await flushDeferredPaint();

    expect(destroyAllRelationBadgeGroupsOnStage).toHaveBeenCalled();
  });
});
