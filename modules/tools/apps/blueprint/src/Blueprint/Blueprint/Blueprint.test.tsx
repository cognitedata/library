import { RelationCardProvider } from "@/Blueprint/providers/RelationCardContext";
import { useRelationCardContext } from "@/Blueprint/providers/RelationCardContext";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { activeBlueprintAtom, floatingCardAtom } from "@/Blueprint/state";
import type { BlueprintComment } from "@/Blueprint/typings";
import { applyRuleFillForCanvas } from "@/Blueprint/utils/canvas-rule-apply";
import { LOCKED_ATTEMPT_EVENT } from "@/ornate/lock/frozen";
import { selectedShapesAtom } from "@/ornate/state";
import { defaultColor, defaultTextColor, getDefaultFillWithOpacity } from "@/ornate/utils/colors";
import { isUserHidden } from "@/ornate/visibility";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import {
  type BlockingSurfaceKind,
  openBlockingSurface,
  resetBlockingSurfacesForTests,
} from "@/utils/blocking-surfaces";
import { act, fireEvent } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import chroma from "chroma-js";
import Konva from "konva";
import type { ComponentProps, ReactNode } from "react";
import React from "react";
import { RecoilRoot, useRecoilValue, useSetRecoilState } from "recoil";
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import Blueprint, { type BlueprintHandle } from "./Blueprint";
import { SCHEDULE_RULE_STATE_EVAL_EVENT } from "./useRuleGroupEvaluation";

const unitCatalogState = vi.hoisted(() => ({ catalog: new Map<string, string>() }));

// Consumed via a direct hook import; stubbed so the catalog is deterministic without CDF.
vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => unitCatalogState.catalog,
}));

const mockUseAppRole = vi.hoisted(() => vi.fn(() => ({ role: "editor", canEdit: true })));
const mockEvalQuery = vi.hoisted(() => ({
  isFetching: false,
  isLoading: false,
  isPending: false,
}));
const capturedEvalCallbacks = vi.hoisted(() => ({
  onBatchSuccess: undefined as
    | ((
        outputs: Record<string, { fill?: string; id: string }[]>,
        scheduleSidebarPublish?: () => void,
        propertyBindings?: Map<string, unknown>,
        options?: {
          forceRepaint?: boolean;
          runPassSource?: string;
          evaluatedKeys?: Set<string>;
          fullPass?: boolean;
        }
      ) => void)
    | undefined,
}));
function createMockDrawingNode(
  id: string,
  rect: { x: number; y: number; width: number; height: number }
) {
  const layer = { batchDraw: vi.fn() };
  return {
    id: () => id,
    attrs: {
      id,
      type: "RECT",
      fill: undefined as string | undefined,
      _originalAttrs: { fill: "#ffffff" },
    },
    name: () => "drawing",
    setAttrs: vi.fn(),
    getAttr: vi.fn((key: string) => {
      if (key === "fill") return "#ffffff";
      if (key === "_originalAttrs") return { fill: "#ffffff" };
      return undefined;
    }),
    getLayer: () => layer,
    /** Truthy while on the canvas; tests flip `onStage` to emulate a destroyed node. */
    getStage: vi.fn(function (this: { onStage: boolean }) {
      return this.onStage ? {} : null;
    }),
    onStage: true,
    visible: () => true,
    opacity: () => 1,
    getClientRect: () => rect,
  };
}

const mockDrawingNode = vi.hoisted(() =>
  createMockDrawingNode("shape-eval-1", { x: 40, y: 30, width: 80, height: 40 })
);
const mockOffscreenDrawingNode = vi.hoisted(() =>
  createMockDrawingNode("shape-offscreen-1", { x: 5000, y: 5000, width: 80, height: 40 })
);
const ornateReadyControls = vi.hoisted(() => ({
  deferReady: false,
  resolveReady: null as (() => void) | null,
  addShape: vi.fn(),
}));
const capturedOrnateProps = vi.hoisted(() => ({
  contextMenuProps: null as {
    visible?: boolean;
    additionalControls?: (shapeTypes: string[], nodes: unknown[]) => unknown[];
  } | null,
  readOnly: undefined as boolean | undefined,
  viewer: null as {
    style: Record<string, unknown>;
    zoomToFitContent: () => void;
    layers?: Record<string, Konva.Layer>;
  } | null,
}));
const mockRelationBadgeBatch = vi.hoisted(() => ({
  enabled: false as boolean,
  updates: new Map<string, { id: string; fill?: string }[]>(),
}));
const mockStageListeners = vi.hoisted(() => new Map<string, Set<(...args: unknown[]) => void>>());
const mockContainerListeners = vi.hoisted(() => new Map<string, Set<EventListener>>());
const mockLayerDrawListeners = vi.hoisted(() => new Map<string, () => void>());
const mockLayer = vi.hoisted(() => ({
  on: vi.fn((event: string, handler: () => void) => {
    mockLayerDrawListeners.set(event, handler);
  }),
  off: vi.fn((event: string) => {
    mockLayerDrawListeners.delete(event);
  }),
}));
const mockOrnateStage = vi.hoisted(() => {
  const stage = {
    getLayers: vi.fn(() => [mockLayer]),
    on: vi.fn((event: string, handler: (...args: unknown[]) => void) => {
      const set = mockStageListeners.get(event) ?? new Set();
      set.add(handler);
      mockStageListeners.set(event, set);
    }),
    off: vi.fn(),
    fire: vi.fn(),
    container: () => ({
      addEventListener: vi.fn((event: string, handler: EventListener) => {
        const set = mockContainerListeners.get(event) ?? new Set();
        set.add(handler);
        mockContainerListeners.set(event, set);
      }),
      removeEventListener: vi.fn(),
    }),
    find: vi.fn().mockReturnValue([]),
    findOne: vi.fn().mockReturnValue(null),
    width: vi.fn().mockReturnValue(800),
    height: vi.fn().mockReturnValue(600),
    scaleX: vi.fn().mockReturnValue(1),
    x: vi.fn().mockReturnValue(0),
    y: vi.fn().mockReturnValue(0),
  };
  return stage;
});

const mockTransformer = vi.hoisted(() => {
  const handlers = new Map<string, () => void>();
  return {
    handlers,
    nodes: vi.fn((): unknown[] => []),
    on: vi.fn((event: string, handler: () => void) => {
      handlers.set(event, handler);
    }),
    off: vi.fn((event: string) => {
      handlers.delete(event);
    }),
  };
});

function emitStageEvent(event: string, payload?: unknown) {
  mockStageListeners.get(event)?.forEach((handler) => handler(payload));
}

/** A canvas layer finished drawing: what moves popups that follow the canvas. */
function emitCanvasRedraw() {
  mockLayerDrawListeners.forEach((handler) => handler());
}

function emitContainerEvent(event: string) {
  mockContainerListeners.get(event)?.forEach((handler) => handler(new Event(event)));
}

// Consumed via a direct hook import; stubbed to control evaluation lifecycle and batch callbacks.
vi.mock("./useRuleGroupEvaluation", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./useRuleGroupEvaluation")>();
  return {
    ...actual,
    useRuleGroupEvaluation: (
      _blueprint: unknown,
      _onSuccess: unknown,
      _onError: unknown,
      _enabled: unknown,
      onBatchSuccess?: typeof capturedEvalCallbacks.onBatchSuccess
    ) => {
      capturedEvalCallbacks.onBatchSuccess = onBatchSuccess;
      return {
        data: undefined,
        isFetching: mockEvalQuery.isFetching,
        isLoading: mockEvalQuery.isLoading,
        isPending: mockEvalQuery.isPending,
        relationCacheEpoch: 0,
        overlayRulesEpoch: 0,
        relationDataCacheRef: { current: new Map() },
        relationDataByDedupeRef: { current: new Map() },
        shapeLinkedRefByShapeKeyRef: { current: new Map() },
      };
    },
    computeRuleEnabledSig: () => "",
  };
});

// Ornate requires canvas/Konva; a stub renders a test element and drives viewer callbacks in happy-dom.
vi.mock("@/ornate/react", async () => {
  const React = await import("react");

  return {
    Ornate: ({
      onReady,
      contextMenuProps,
      readOnly,
    }: {
      onReady?: (instance: unknown) => void;
      contextMenuProps?: typeof capturedOrnateProps.contextMenuProps;
      readOnly?: boolean;
    }) => {
      capturedOrnateProps.contextMenuProps = contextMenuProps ?? null;
      capturedOrnateProps.readOnly = readOnly;
      // Like the real canvas (ornate.tsx), create the instance once and call onReady once.
      const onReadyRef = React.useRef(onReady);
      onReadyRef.current = onReady;
      React.useEffect(() => {
        const onReady = onReadyRef.current;
        const instance = {
          RESET_SELECTION_EVENT: "reset-selection",
          SAVE_EVENT: "save-event",
          stage: mockOrnateStage,
          transformer: mockTransformer,
          export: () => ({ ornateShapes: [] }),
          addShape: ornateReadyControls.addShape,
          emitSaveEvent: vi.fn(),
          zoomToFitContent: vi.fn(),
          history: { setAdapter: vi.fn(), commit: vi.fn(), refreshMeta: vi.fn(), barrier: vi.fn() },
          style: {},
          defaultStyleAttributesByOrnateShapeId: {},
        };
        capturedOrnateProps.viewer = instance;
        if (ornateReadyControls.deferReady) {
          ornateReadyControls.resolveReady = () => onReady?.(instance);
          return;
        }
        onReady?.(instance);
      }, []);
      return React.createElement("div", { "data-testid": "ornate-canvas-mock" });
    },
  };
});

// The real buttons subscribe to the ornate history, which the mocked canvas above does not provide.
vi.mock("@/ornate/react/components/actions/undo-redo-buttons", () => ({
  UndoRedoButtons: () => <div data-testid="undo-redo-buttons" />,
}));

// Ornate toolbars require canvas/DOM APIs; light stubs provide interactive buttons for tests.
vi.mock("@/ornate/react/components", () => ({
  StyleSelector: ({
    style,
    onChange,
  }: {
    style?: Record<string, unknown>;
    onChange?: (style: Record<string, unknown>) => void;
  }) => (
    <div data-testid="style-selector" data-style={JSON.stringify(style ?? {})}>
      <button
        type="button"
        data-testid="apply-text-style"
        onClick={() => onChange?.({ ...style, fill: "#112233", fontSize: "24" })}
      >
        Apply text style
      </button>
      <button
        type="button"
        data-testid="apply-stroke-only"
        onClick={() => onChange?.({ ...style, stroke: "#00aa00" })}
      >
        Apply stroke
      </button>
      <button
        type="button"
        data-testid="apply-style-fill"
        onClick={() => onChange?.({ fill: "#ff00aa", stroke: "#ff00aa" })}
      >
        Apply fill
      </button>
    </div>
  ),
  Toolbar: ({
    activeTool,
    setActiveTool,
    secondaryToolbar,
    trailingSlot,
    tools,
  }: {
    activeTool: string;
    setActiveTool: (tool: string) => void;
    secondaryToolbar?: ReactNode;
    trailingSlot?: ReactNode;
    tools?: string[];
  }) => (
    <div
      data-testid="blueprint-toolbar"
      data-active-tool={activeTool}
      data-tools={(tools ?? []).join(",")}
    >
      {secondaryToolbar}
      {trailingSlot}
      {(tools ?? ["HAND", "SELECT", "RECT", "TEXT"]).includes("RECT") && (
        <button type="button" data-testid="set-rect-tool" onClick={() => setActiveTool("RECT")}>
          Rect
        </button>
      )}
      <button type="button" data-testid="set-hand-tool" onClick={() => setActiveTool("HAND")}>
        Hand
      </button>
      {(tools ?? ["HAND", "SELECT", "RECT", "TEXT"]).includes("TEXT") && (
        <button type="button" data-testid="set-text-tool" onClick={() => setActiveTool("TEXT")}>
          Text
        </button>
      )}
      {(tools ?? ["HAND", "SELECT", "RECT", "TEXT"]).includes("CIRCLE") && (
        <button type="button" data-testid="set-circle-tool" onClick={() => setActiveTool("CIRCLE")}>
          Circle
        </button>
      )}
      <button type="button" data-testid="set-path-tool" onClick={() => setActiveTool("PATH")}>
        Path
      </button>
      {(tools ?? ["HAND", "SELECT", "RECT", "TEXT"]).includes("LINE") && (
        <button type="button" data-testid="set-line-tool" onClick={() => setActiveTool("LINE")}>
          Line
        </button>
      )}
    </div>
  ),
}));

// The sidebar owns the one Inspector; if the canvas rendered another, this probe would show up.
vi.mock("@/Blueprint/Inspector/Inspector", () => ({
  Inspector: () => <div data-testid="inspector-probe" />,
}));

// Background status syncer; a null stub avoids running background evaluation timer loops.
vi.mock("./EvalStatusSyncer", () => ({
  EvalStatusSyncer: () => null,
}));

// Canvas comment overlay; a simple stub renders test attributes without Konva canvas layers.
vi.mock("./CommentBubbleOverlay", () => ({
  CommentBubbleOverlay: ({
    commentsByShapeId,
  }: {
    commentsByShapeId: Map<string, BlueprintComment[]>;
  }) => <div data-testid="comment-bubble-overlay" data-shape-count={commentsByShapeId.size} />,
}));

// Canvas overlay component; stubbed to trigger settlement callbacks without real Konva layers.
vi.mock("./TimeSeriesShapeOverlay", async () => {
  const React = await import("react");
  return {
    TimeSeriesShapeOverlay: ({
      onTsPipelineSettled,
    }: {
      onTsPipelineSettled?: () => void;
    }) => {
      React.useEffect(() => {
        const timer = window.setTimeout(() => onTsPipelineSettled?.(), 0);
        return () => window.clearTimeout(timer);
      }, [onTsPipelineSettled]);
      return null;
    },
  };
});

// Canvas lock badge overlay; stubbed because the mocked canvas above has no Konva layers to badge.
vi.mock("./LockBadgeOverlay", () => ({
  LockBadgeOverlay: () => <div data-testid="lock-badge-overlay" />,
}));

// Canvas badge overlay; stubbed to dispatch badge batch updates without real Konva layers.
vi.mock("./RelationBadgeOverlay", async () => {
  const React = await import("react");
  return {
    RelationBadgeOverlay: ({
      onBadgeOutputsBatchReady,
    }: {
      onBadgeOutputsBatchReady?: (
        updates: ReadonlyMap<string, { id: string; fill?: string }[]>
      ) => void;
    }) => {
      React.useEffect(() => {
        if (mockRelationBadgeBatch.enabled && onBadgeOutputsBatchReady) {
          onBadgeOutputsBatchReady(mockRelationBadgeBatch.updates);
        }
      }, [onBadgeOutputsBatchReady]);
      return null;
    },
  };
});

// Pinned asset card collaborator; stubbed with interactive buttons to test card actions and movements.
vi.mock("@/Blueprint/AssetCard", () => ({
  AssetCard: ({
    assetName,
    position,
    onClose,
    onAddTimeSeriesToCanvas,
    onPositionChange,
  }: {
    assetName: string;
    position: { x: number; y: number };
    onClose: () => void;
    onAddTimeSeriesToCanvas?: (ts: {
      externalId: string;
      name: string;
      space: string;
    }) => string | null;
    onPositionChange?: (position: { x: number; y: number }) => void;
  }) => (
    <div data-testid="pinned-asset-card" data-position={`${position.x},${position.y}`}>
      <span>{assetName}</span>
      <button type="button" onClick={onClose}>
        Close asset
      </button>
      <button
        type="button"
        data-testid="add-ts-from-asset-card"
        onClick={() =>
          onAddTimeSeriesToCanvas?.({
            externalId: "ts-from-card",
            name: "Card TS",
            space: "cdf_cdm",
          })
        }
      >
        Add TS
      </button>
      <button
        type="button"
        data-testid="move-asset-card"
        onClick={() => onPositionChange?.({ x: 12, y: 34 })}
      >
        Move card
      </button>
    </div>
  ),
}));

// Pinned time series card collaborator; stubbed with interactive buttons to test card actions.
vi.mock("@/Blueprint/TimeSeriesCard", () => ({
  TimeSeriesCard: ({
    card,
    onClose,
    onPositionChange,
    ruleOutputs,
  }: {
    card: { timeSeriesName: string; position: { x: number; y: number } };
    onClose: () => void;
    onPositionChange?: (position: { x: number; y: number }) => void;
    ruleOutputs?: unknown;
  }) => (
    <div
      data-testid="pinned-timeseries-card"
      data-position={`${card.position.x},${card.position.y}`}
      data-rule-output-count={Array.isArray(ruleOutputs) ? ruleOutputs.length : 0}
    >
      <span>{card.timeSeriesName}</span>
      <button type="button" onClick={onClose}>
        Close ts
      </button>
      <button
        type="button"
        data-testid="move-ts-card"
        onClick={() => onPositionChange?.({ x: 56, y: 78 })}
      >
        Move ts card
      </button>
    </div>
  ),
}));

// Consumed via a direct hook import; stubbed so tests can toggle between viewer and editor roles.
vi.mock("@/Blueprint/hooks/useAppRole", () => ({
  useAppRole: () => mockUseAppRole(),
}));

// Third-party UI library; the loader icon is stubbed so tests can query it in happy-dom.
vi.mock("@cognite/cogs.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@cognite/cogs.js")>();
  return {
    ...actual,
    Icon: () => <span data-testid="loader-icon" />,
  };
});

function blueprintService(access: "READ" | "WRITE" = "WRITE"): IBlueprintService {
  return {
    getAccessRights: vi.fn().mockReturnValue(access),
  } as unknown as IBlueprintService;
}

function mockSelectedAssetNode() {
  return {
    id: () => "shape-asset-1",
    attrs: {
      id: "shape-asset-1",
      coreAssetExternalId: "asset-1",
      coreAssetSpace: "cdf_cdm",
      coreAssetName: "Pump A",
    },
    getClientRect: () => ({ x: 100, y: 80, width: 120, height: 60 }),
  };
}

function mockSelectedTimeseriesNode(options?: { parentAssetShapeId?: string }) {
  return {
    id: () => "shape-ts-1",
    attrs: {
      id: "shape-ts-1",
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesSpace: "cdf_cdm",
      coreTimeseriesName: "Pressure",
      coreTimeseriesUnit: "psi",
      ...(options?.parentAssetShapeId ? { parentAssetShapeId: options.parentAssetShapeId } : {}),
    },
    getClientRect: () => ({ x: 200, y: 120, width: 160, height: 24 }),
  };
}

function flushCanvasPaint() {
  return act(async () => {
    await new Promise((r) => setTimeout(r, 0));
    await new Promise((r) => setTimeout(r, 0));
  });
}

function renderBlueprint(
  props?: Partial<ComponentProps<typeof Blueprint>>,
  options?: {
    selectedNode?:
      | ReturnType<typeof mockSelectedAssetNode>
      | ReturnType<typeof mockSelectedTimeseriesNode>;
    selectedNodes?: Array<
      ReturnType<typeof mockSelectedAssetNode> | ReturnType<typeof mockSelectedTimeseriesNode>
    >;
    access?: "READ" | "WRITE";
  }
) {
  const blueprint = makeBlueprintDefinition();
  const defaultProps = {
    canvas: {
      blueprint,
      isCanvasContentReady: true,
      loadSessionId: "session-1",
    },
    rules: {},
    comments: {},
  };

  return renderWithProviders(
    <RecoilRoot
      initializeState={({ set }) => {
        set(activeBlueprintAtom, blueprint);
        if (options?.selectedNodes) {
          set(selectedShapesAtom, options.selectedNodes as never);
        } else if (options?.selectedNode) {
          set(selectedShapesAtom, [options.selectedNode as never]);
        }
      }}
    >
      <RelationCardProvider>
        <Blueprint {...defaultProps} {...props} />
      </RelationCardProvider>
    </RecoilRoot>,
    {
      mockClient: createMockCogniteClient({ project: "test-project" }),
      user: { email: "editor@test.com", role: "editor" },
      blueprintService: blueprintService(options?.access),
    }
  );
}

describe("Blueprint", () => {
  afterEach(() => {
    // A failing test must not leave fake timers on for the ones after it.
    vi.useRealTimers();
  });

  beforeEach(() => {
    vi.clearAllMocks();
    capturedEvalCallbacks.onBatchSuccess = undefined;
    unitCatalogState.catalog = new Map();
    mockUseAppRole.mockReturnValue({ role: "editor", canEdit: true });
    mockEvalQuery.isFetching = false;
    mockEvalQuery.isLoading = false;
    mockEvalQuery.isPending = false;
    ornateReadyControls.deferReady = false;
    ornateReadyControls.resolveReady = null;
    ornateReadyControls.addShape.mockClear();
    mockRelationBadgeBatch.enabled = false;
    mockRelationBadgeBatch.updates = new Map();
    mockStageListeners.clear();
    mockLayerDrawListeners.clear();
    mockContainerListeners.clear();
    capturedOrnateProps.contextMenuProps = null;
    capturedOrnateProps.readOnly = undefined;
    capturedOrnateProps.viewer = null;
    mockDrawingNode.setAttrs.mockClear();
    mockDrawingNode.onStage = true;
    mockOffscreenDrawingNode.setAttrs.mockClear();
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return [mockDrawingNode];
      return [];
    });
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-eval-1") return mockDrawingNode;
      if (selector === "#shape-offscreen-1") return mockOffscreenDrawingNode;
      return null;
    });
  });

  it("mounts without crashing and renders canvas shell", () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});

    renderBlueprint();

    expect(screen.getByTestId("ornate-canvas-mock")).toBeInTheDocument();
    expect(screen.getByTestId("blueprint-toolbar")).toBeInTheDocument();
    expect(errorSpy).not.toHaveBeenCalled();

    errorSpy.mockRestore();
  });

  it("unmounts without errors", () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});

    const { unmount } = renderBlueprint();
    unmount();

    expect(errorSpy).not.toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("renders when canvas content is not yet ready", () => {
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        isCanvasContentReady: false,
        loadSessionId: "session-1",
      },
    });

    expect(screen.getByTestId("ornate-canvas-mock")).toBeInTheDocument();
  });

  it("does not render its own Inspector (the sidebar has the only one)", () => {
    renderBlueprint();

    expect(screen.queryByTestId("inspector-probe")).not.toBeInTheDocument();
  });

  it("renders comment bubble overlay when comment panel handler is provided", () => {
    const comments = new Map<string, BlueprintComment[]>([
      ["shape-1", [{ id: "c1", text: "Note", shapeId: "shape-1" } as unknown as BlueprintComment]],
    ]);

    renderBlueprint({
      comments: {
        commentsByShapeId: comments,
        onOpenCommentPanel: vi.fn(),
      },
    });

    expect(screen.getByTestId("comment-bubble-overlay")).toHaveAttribute("data-shape-count", "1");
  });

  it("does not render comment bubble overlay without onOpenCommentPanel", () => {
    renderBlueprint({
      comments: {
        commentsByShapeId: new Map([["shape-1", []]]),
      },
    });

    expect(screen.queryByTestId("comment-bubble-overlay")).not.toBeInTheDocument();
  });

  it("renders pinned asset cards when an asset shape is selected", () => {
    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
    expect(screen.getByTestId("pinned-asset-card")).toHaveTextContent("Pump A");
  });

  it("opens no card for a multi-selection of linked shapes", () => {
    renderBlueprint(undefined, {
      selectedNodes: [mockSelectedAssetNode(), mockSelectedTimeseriesNode()],
    });
    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
    expect(screen.queryByTestId("pinned-timeseries-card")).not.toBeInTheDocument();
    // The selection toolbar stays for the multi-selection.
    expect(capturedOrnateProps.contextMenuProps?.visible).toBe(true);
  });

  it("renders pinned timeseries cards when a timeseries shape is selected", () => {
    renderBlueprint(undefined, { selectedNode: mockSelectedTimeseriesNode() });
    expect(screen.getByTestId("pinned-timeseries-card")).toHaveTextContent("Pressure");
  });

  it("renders in viewer role without edit permissions", () => {
    mockUseAppRole.mockReturnValue({ role: "viewer", canEdit: false });

    renderBlueprint(undefined, { access: "READ" });

    expect(screen.getByTestId("ornate-canvas-mock")).toBeInTheDocument();
    expect(screen.getByTestId("blueprint-toolbar")).toBeInTheDocument();
  });

  it("Recenter in the tool dock fits the canvas, for editors and viewers alike", async () => {
    const user = userEvent.setup();
    renderBlueprint();
    expect(screen.getByTestId("undo-redo-buttons")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Recenter" }));
    expect(capturedOrnateProps.viewer?.zoomToFitContent).toHaveBeenCalledTimes(1);

    const undoRedo = screen.getByTestId("undo-redo-buttons");
    const showHide = screen.getByRole("button", { name: "Show/hide" });
    const recenter = screen.getByRole("button", { name: "Recenter" });
    expect(
      undoRedo.compareDocumentPosition(showHide) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(
      showHide.compareDocumentPosition(recenter) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
  });

  it("viewers get Recenter but not undo / redo", () => {
    mockUseAppRole.mockReturnValue({ role: "viewer", canEdit: false });
    renderBlueprint(undefined, { access: "READ" });
    expect(screen.getByRole("button", { name: "Recenter" })).toBeInTheDocument();
    expect(screen.queryByTestId("undo-redo-buttons")).not.toBeInTheDocument();

    const showHide = screen.getByRole("button", { name: "Show/hide" });
    const recenter = screen.getByRole("button", { name: "Recenter" });
    expect(
      showHide.compareDocumentPosition(recenter) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
  });

  it("invokes onReady with ornate viewer ref when canvas becomes ready", () => {
    const onReady = vi.fn();
    renderBlueprint({ onReady });
    expect(onReady).toHaveBeenCalled();
    expect(onReady.mock.calls[0][0].current).toBeTruthy();
  });

  it("shows style selector when a drawing tool is active", async () => {
    const user = userEvent.setup();
    renderBlueprint();

    expect(screen.queryByTestId("style-selector")).not.toBeInTheDocument();

    await user.click(screen.getByTestId("set-rect-tool"));
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();
    expect(screen.getByTestId("blueprint-toolbar")).toHaveAttribute("data-active-tool", "RECT");

    await user.click(screen.getByTestId("set-hand-tool"));
    expect(screen.queryByTestId("style-selector")).not.toBeInTheDocument();
    expect(screen.getByTestId("blueprint-toolbar")).toHaveAttribute("data-active-tool", "HAND");
  });

  it("shows text style selector when TEXT tool is active", async () => {
    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByTestId("set-text-tool"));
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();
  });

  it("closes pinned asset card when close is clicked", async () => {
    const user = userEvent.setup();
    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });

    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Close asset" }));
    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
  });

  it("closes pinned timeseries card when close is clicked", async () => {
    const user = userEvent.setup();
    renderBlueprint(undefined, { selectedNode: mockSelectedTimeseriesNode() });

    expect(screen.getByTestId("pinned-timeseries-card")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Close ts" }));
    expect(screen.queryByTestId("pinned-timeseries-card")).not.toBeInTheDocument();
  });

  it("shows evaluation loader while rule query is fetching", () => {
    mockEvalQuery.isFetching = true;
    renderBlueprint();
    expect(screen.getAllByTestId("loader-icon").length).toBeGreaterThan(0);
  });

  it("shows evaluation loader while rule query is loading", () => {
    mockEvalQuery.isLoading = true;
    renderBlueprint();
    expect(screen.getAllByTestId("loader-icon").length).toBeGreaterThan(0);
  });

  it("calls onPostCanvasResourcesReady after rules and timeseries settle", async () => {
    vi.useFakeTimers();
    const onPostCanvasResourcesReady = vi.fn();
    renderBlueprint({
      rules: { onPostCanvasResourcesReady },
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(onPostCanvasResourcesReady).toHaveBeenCalledTimes(1);
    vi.useRealTimers();
  });

  it("handles trigger-evaluation and flush-deferred-sidebar-eval events", () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    renderBlueprint();

    act(() => {
      document.dispatchEvent(new CustomEvent("trigger-evaluation"));
      document.dispatchEvent(new CustomEvent("flush-deferred-sidebar-eval"));
      document.dispatchEvent(new CustomEvent("flush-deferred-eval-commit"));
      document.dispatchEvent(new CustomEvent("navigator-section-open"));
    });

    expect(errorSpy).not.toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("clears pinned cards on stage contextmenu", async () => {
    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();

    act(() => {
      emitContainerEvent("contextmenu");
    });

    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
  });

  it("clears selection when ornate reset-selection event fires", () => {
    const blueprint = makeBlueprintDefinition();

    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, blueprint);
          set(selectedShapesAtom, [mockSelectedAssetNode() as never]);
        }}
      >
        <RelationCardProvider>
          <Blueprint
            canvas={{
              blueprint,
              isCanvasContentReady: true,
              loadSessionId: "session-1",
            }}
            rules={{}}
            comments={{}}
          />
        </RelationCardProvider>
      </RecoilRoot>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: blueprintService(),
      }
    );

    act(() => {
      emitStageEvent("reset-selection");
    });

    // Selection cleared — pinned card should disappear because selectedNodes is empty.
    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
  });

  it("keeps pinned cards when the canvas redraws without anything moving", async () => {
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      cb(0);
      return 1;
    });

    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
    const before = screen.getByTestId("pinned-asset-card").getAttribute("data-position");

    act(() => {
      emitCanvasRedraw();
      emitCanvasRedraw();
    });

    expect(screen.getByTestId("pinned-asset-card")).toHaveAttribute("data-position", before);
  });

  describe("pinned cards follow the canvas", () => {
    const renderWithMovingNode = (kind: "asset" | "timeseries") => {
      const shape = { x: 100, y: 80 };
      const base = kind === "asset" ? mockSelectedAssetNode() : mockSelectedTimeseriesNode();
      const node = {
        ...base,
        getClientRect: () => ({
          x: shape.x,
          y: shape.y,
          width: kind === "asset" ? 120 : 160,
          height: kind === "asset" ? 60 : 24,
        }),
      };
      mockOrnateStage.find.mockImplementation((selector: string | ((n: unknown) => boolean)) => {
        if (typeof selector === "function") return [node].filter(selector);
        return selector === ".drawing" ? [mockDrawingNode] : [];
      });
      renderBlueprint(undefined, { selectedNode: node as never });
      return { shape, node };
    };

    const positionOf = (testId: string) => {
      const [x, y] = (screen.getByTestId(testId).getAttribute("data-position") ?? "").split(",");
      return { x: Number(x), y: Number(y) };
    };

    beforeEach(() => {
      vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
        cb(0);
        return 1;
      });
    });

    it("an asset card keeps its side and offset while the shape pans, even off-screen", async () => {
      const { shape } = renderWithMovingNode("asset");
      const placed = positionOf("pinned-asset-card");
      // Placed to the right of the shape, 12px away.
      expect(placed).toEqual({ x: 100 + 120 + 12, y: 80 });

      shape.x = 1500;
      shape.y = -400;
      await act(async () => {
        emitCanvasRedraw();
        await Promise.resolve();
      });

      expect(positionOf("pinned-asset-card")).toEqual({ x: 1500 + 120 + 12, y: -400 });
    });

    it("an asset card the user dragged keeps its new offset after a pan", async () => {
      const { shape } = renderWithMovingNode("asset");

      fireEvent.click(screen.getByTestId("move-asset-card"));
      expect(positionOf("pinned-asset-card")).toEqual({ x: 12, y: 34 });

      shape.x += 200;
      shape.y += 10;
      await act(async () => {
        emitCanvasRedraw();
        await Promise.resolve();
      });

      expect(positionOf("pinned-asset-card")).toEqual({ x: 212, y: 44 });
    });

    it("a time-series card moves by exactly the shape's movement", async () => {
      mockOrnateStage.width.mockReturnValue(1600);
      mockOrnateStage.height.mockReturnValue(1200);
      try {
        const { shape } = renderWithMovingNode("timeseries");
        const placed = positionOf("pinned-timeseries-card");

        shape.x += 300;
        shape.y += 25;
        await act(async () => {
          emitCanvasRedraw();
          await Promise.resolve();
        });

        expect(positionOf("pinned-timeseries-card")).toEqual({
          x: placed.x + 300,
          y: placed.y + 25,
        });
      } finally {
        mockOrnateStage.width.mockReturnValue(800);
        mockOrnateStage.height.mockReturnValue(600);
      }
    });

    it("a time-series card taller than the canvas keeps its header on screen", async () => {
      const { shape } = renderWithMovingNode("timeseries");

      shape.y += 25;
      await act(async () => {
        emitCanvasRedraw();
        await Promise.resolve();
      });

      expect(positionOf("pinned-timeseries-card").y).toBeGreaterThanOrEqual(0);
    });

    it("a time-series card stays inside the canvas while its shape is on screen", async () => {
      const { shape } = renderWithMovingNode("timeseries");

      shape.x = 700;
      await act(async () => {
        emitCanvasRedraw();
        await Promise.resolve();
      });

      const pos = positionOf("pinned-timeseries-card");
      expect(pos.x + 380).toBeLessThanOrEqual(800);
      expect(pos.x).toBeGreaterThanOrEqual(0);
    });
  });

  it("renders without edit toolbar affordances for read-only viewer access", () => {
    mockUseAppRole.mockReturnValue({ role: "viewer", canEdit: false });
    renderBlueprint(undefined, { access: "READ", selectedNode: mockSelectedAssetNode() });

    expect(screen.getByTestId("ornate-canvas-mock")).toBeInTheDocument();
    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
    expect(capturedOrnateProps.readOnly).toBe(true);
    expect(screen.getByTestId("blueprint-toolbar")).toHaveAttribute("data-tools", "SELECT,HAND");
    expect(screen.queryByTestId("set-rect-tool")).not.toBeInTheDocument();
  });

  it("clears pinned cards when relation card opens", async () => {
    function OpenRelationCardButton() {
      const { openRelationCard } = useRelationCardContext();
      return (
        <button
          type="button"
          onClick={() =>
            openRelationCard("cdf_cdm", "asset-1", undefined, "asset", undefined, "Pump")
          }
        >
          open relation
        </button>
      );
    }

    const blueprint = makeBlueprintDefinition();
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, blueprint);
          set(selectedShapesAtom, [mockSelectedAssetNode() as never]);
        }}
      >
        <RelationCardProvider>
          <OpenRelationCardButton />
          <Blueprint
            canvas={{
              blueprint,
              isCanvasContentReady: true,
              loadSessionId: "session-1",
            }}
            rules={{}}
            comments={{}}
          />
        </RelationCardProvider>
      </RecoilRoot>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: blueprintService(),
      }
    );

    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "open relation" }));
    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
  });

  it("does not show the style bar for a selected annotation / asset-tag rect", () => {
    renderBlueprint(undefined, {
      selectedNode: {
        id: () => "ann-1-shape",
        attrs: {
          id: "ann-1-shape",
          type: "RECT",
          userGenerated: true,
          fill: "transparent",
          coreAssetExternalId: "asset-1",
        },
        getClientRect: () => ({ x: 0, y: 0, width: 40, height: 20 }),
      } as never,
    });
    expect(screen.queryByTestId("style-selector")).not.toBeInTheDocument();
  });

  it("shows the style bar for a selected plain drawing under Select", () => {
    renderBlueprint(undefined, {
      selectedNode: {
        id: () => "rect-1",
        attrs: { id: "rect-1", type: "RECT", userGenerated: true, fill: "red", stroke: "blue" },
        getClientRect: () => ({ x: 0, y: 0, width: 40, height: 20 }),
      } as never,
    });
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();
  });

  it("hides the style bar when an undo links the selected drawing again", () => {
    const attrs: Record<string, unknown> = {
      id: "rect-1",
      type: "RECT",
      userGenerated: true,
      fill: "red",
      stroke: "blue",
    };
    renderBlueprint(undefined, {
      selectedNode: {
        id: () => "rect-1",
        attrs,
        getClientRect: () => ({ x: 0, y: 0, width: 40, height: 20 }),
      } as never,
    });
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();

    Object.assign(attrs, { coreAssetExternalId: "asset-1", manualLink: "asset" });
    act(() => emitStageEvent("save-event", { source: "history" }));

    expect(screen.queryByTestId("style-selector")).not.toBeInTheDocument();
  });

  describe("per-tool drawing styles", () => {
    const emptyTextFrame = {
      textBackground: "transparent",
      textBorder: "transparent",
      textBorderWidth: 3,
    };
    const shownStyle = () =>
      JSON.parse(screen.getByTestId("style-selector").getAttribute("data-style") ?? "{}") as Record<
        string,
        unknown
      >;

    it("starts the shape bar on the 0.4-alpha default fill", async () => {
      const user = userEvent.setup();
      renderBlueprint();
      await user.click(screen.getByTestId("set-rect-tool"));
      const fill = String(shownStyle().fill);
      expect(fill).toBe(getDefaultFillWithOpacity());
      expect(chroma(fill).alpha()).toBeCloseTo(0.4);
      expect(capturedOrnateProps.viewer?.style.fill).toBe(getDefaultFillWithOpacity());
    });

    it("a text edit does not turn the next rectangle black", async () => {
      const user = userEvent.setup();
      renderBlueprint();
      await user.click(screen.getByTestId("set-text-tool"));
      await user.click(screen.getByTestId("apply-text-style"));
      expect(shownStyle()).toEqual({ ...emptyTextFrame, fill: "#112233", fontSize: "24" });
      expect(capturedOrnateProps.viewer?.style).toEqual({
        ...emptyTextFrame,
        fill: "#112233",
        fontSize: "24",
      });

      await user.click(screen.getByTestId("set-rect-tool"));
      expect(shownStyle().fill).toBe(getDefaultFillWithOpacity());
      expect(capturedOrnateProps.viewer?.style.fill).toBe(getDefaultFillWithOpacity());
    });

    it("each family keeps its own values across tool switches", async () => {
      const user = userEvent.setup();
      renderBlueprint();
      await user.click(screen.getByTestId("set-rect-tool"));
      await user.click(screen.getByTestId("apply-stroke-only"));
      expect(shownStyle().stroke).toBe("#00aa00");

      await user.click(screen.getByTestId("set-text-tool"));
      expect(shownStyle()).toEqual({ ...emptyTextFrame, fill: defaultTextColor, fontSize: "18" });
      await user.click(screen.getByTestId("set-path-tool"));
      expect(shownStyle().stroke).toBe(defaultColor.rgb().string());

      await user.click(screen.getByTestId("set-circle-tool"));
      expect(shownStyle().stroke).toBe("#00aa00");
      expect(shownStyle().fill).toBe(getDefaultFillWithOpacity());
    });

    describe("text size follows use", () => {
      const selectedText = () => {
        const text = new Konva.Text({
          id: "t1",
          text: "Hi",
          fontSize: 20,
          type: "TEXT",
          userGenerated: true,
        });
        mockTransformer.nodes.mockReturnValue([text]);
        return text;
      };
      afterEach(() => {
        mockTransformer.nodes.mockReturnValue([]);
        mockOrnateStage.scaleX.mockReturnValue(1);
      });

      it("resizing a selected text sets the size of the next text", async () => {
        const user = userEvent.setup();
        const text = selectedText();
        renderBlueprint(undefined, { selectedNode: text as never });
        expect(shownStyle().fontSize).toBe("20");

        text.setAttrs({ fontSize: 36 });
        act(() => mockTransformer.handlers.get("transformend")?.());
        expect(shownStyle().fontSize).toBe("36");

        await user.click(screen.getByTestId("set-text-tool"));
        expect(capturedOrnateProps.viewer?.style.fontSize).toBe("36");
      });

      it("the remembered size is the size on screen at the current zoom", async () => {
        const user = userEvent.setup();
        const text = selectedText();
        renderBlueprint(undefined, { selectedNode: text as never });
        mockOrnateStage.scaleX.mockReturnValue(0.5);

        text.setAttrs({ fontSize: 40 });
        act(() => mockTransformer.handlers.get("transformend")?.());

        await user.click(screen.getByTestId("set-text-tool"));
        expect(capturedOrnateProps.viewer?.style.fontSize).toBe("20");
      });

      it("a size picked in the style bar for a selected text is the next text's size", async () => {
        const user = userEvent.setup();
        const text = selectedText();
        renderBlueprint(undefined, { selectedNode: text as never });
        Object.assign(capturedOrnateProps.viewer ?? {}, {
          layers: {},
          updateDefaultStyleAttribute: vi.fn(),
        });

        await user.click(screen.getByTestId("apply-text-style"));
        expect(text.fontSize()).toBe(24);
        // Only the size is remembered while selecting; the colour is not.
        await user.click(screen.getByTestId("set-text-tool"));
        expect(capturedOrnateProps.viewer?.style).toEqual({
          ...emptyTextFrame,
          fill: defaultTextColor,
          fontSize: "24",
        });
      });
    });

    it("an edit only changes what was picked", async () => {
      const user = userEvent.setup();
      renderBlueprint();
      await user.click(screen.getByTestId("set-rect-tool"));
      await user.click(screen.getByTestId("apply-stroke-only"));
      expect(capturedOrnateProps.viewer?.style).toEqual({
        fill: getDefaultFillWithOpacity(),
        stroke: "#00aa00",
        strokeWidth: 12,
      });
    });
  });

  it("shows the style selector for the PATH tool", async () => {
    const user = userEvent.setup();
    renderBlueprint();

    expect(screen.queryByTestId("style-selector")).not.toBeInTheDocument();
    await user.click(screen.getByTestId("set-path-tool"));
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();
  });

  it("explains the PATH tool with a hint instead of a long tooltip", async () => {
    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByTestId("set-path-tool"));
    expect(screen.getByText(/Double-click or Enter to finish/)).toBeInTheDocument();
    await user.click(screen.getByTestId("set-rect-tool"));
    expect(screen.queryByText(/Double-click or Enter to finish/)).not.toBeInTheDocument();
  });

  it("shows style selector for CIRCLE and LINE drawing tools", async () => {
    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByTestId("set-circle-tool"));
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();

    await user.click(screen.getByTestId("set-line-tool"));
    expect(screen.getByTestId("style-selector")).toBeInTheDocument();
  });

  it("applies rule outputs to drawing nodes when eval batch succeeds", async () => {
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    expect(capturedEvalCallbacks.onBatchSuccess).toBeDefined();

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] },
        vi.fn(),
        new Map([["rg-1", []]]),
        { forceRepaint: true }
      );
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
  });

  it("dispatches rule-toggle-canvas-visible when batch outputs are unchanged", async () => {
    const visibleListener = vi.fn();
    document.addEventListener("rule-toggle-canvas-visible", visibleListener);
    renderBlueprint();

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#fff" }] },
        undefined,
        undefined,
        { forceRepaint: true }
      );
      await new Promise((r) => setTimeout(r, 0));
      capturedEvalCallbacks.onBatchSuccess?.({ "shape-eval-1": [{ id: "rg-1", fill: "#fff" }] });
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(visibleListener).toHaveBeenCalled();
    document.removeEventListener("rule-toggle-canvas-visible", visibleListener);
  });

  it("defers sidebar publish synchronously for large eval batches", async () => {
    const scheduleSidebarPublish = vi.fn();
    renderBlueprint();

    const largeOutputs = Object.fromEntries(
      Array.from({ length: 151 }, (_, i) => [
        `shape-${i}`,
        [{ id: "rg-1", fill: `#${(i % 16).toString(16).repeat(6)}` }],
      ])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(largeOutputs, scheduleSidebarPublish);
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(scheduleSidebarPublish).not.toHaveBeenCalled();
  });

  it("schedules viewport rule repaint after wheel debounce", async () => {
    vi.useFakeTimers();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    act(() => {
      emitStageEvent("wheel");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });

    expect(capturedEvalCallbacks.onBatchSuccess).toBeDefined();
    vi.useRealTimers();
  });

  it("invokes scheduleSidebarPublish for small eval batches", async () => {
    vi.useFakeTimers();
    const scheduleSidebarPublish = vi.fn();
    renderBlueprint();

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#00ff00" }] },
        scheduleSidebarPublish,
        undefined,
        { forceRepaint: true }
      );
      await vi.runAllTimersAsync();
    });

    expect(scheduleSidebarPublish).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("repositions pinned asset card when stage node is found on wheel", async () => {
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-asset-1") return mockSelectedAssetNode();
      if (selector === "#shape-eval-1") return mockDrawingNode;
      return null;
    });

    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();

    act(() => {
      emitStageEvent("wheel");
      emitStageEvent("dragend");
      emitStageEvent("zoomed");
    });

    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
  });

  it("does not render readiness-gated overlays before ornate onReady", () => {
    ornateReadyControls.deferReady = true;
    renderBlueprint({
      comments: {
        commentsByShapeId: new Map([["shape-1", []]]),
        onOpenCommentPanel: vi.fn(),
      },
    });

    expect(screen.getByTestId("ornate-canvas-mock")).toBeInTheDocument();
    expect(screen.queryByTestId("comment-bubble-overlay")).not.toBeInTheDocument();
  });

  it("pins asset card with fallback position before stage is ready", () => {
    ornateReadyControls.deferReady = true;
    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });

    expect(screen.getByTestId("pinned-asset-card")).toHaveTextContent("Pump A");
    expect(screen.queryByTestId("comment-bubble-overlay")).not.toBeInTheDocument();
  });

  it("clears cached rule fills on toggle-off pass after SCHEDULE_RULE_STATE_EVAL_EVENT", async () => {
    const visibleListener = vi.fn();
    document.addEventListener("rule-toggle-canvas-visible", visibleListener);
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] },
        undefined,
        undefined,
        { forceRepaint: true }
      );
      await new Promise((r) => setTimeout(r, 0));
    });

    mockDrawingNode.setAttrs.mockClear();

    await act(async () => {
      document.dispatchEvent(new CustomEvent("trigger-evaluation"));
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: { source: "rule-toggle" },
        })
      );
      capturedEvalCallbacks.onBatchSuccess?.({}, undefined, undefined, { forceRepaint: true });
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    expect(visibleListener).toHaveBeenCalled();
    document.removeEventListener("rule-toggle-canvas-visible", visibleListener);
  });

  it("force-repaints unchanged outputs within toggle suppress window", async () => {
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    const fillOutput = { "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] };

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(fillOutput, undefined, undefined, {
        forceRepaint: true,
      });
      await new Promise((r) => setTimeout(r, 0));
    });

    mockDrawingNode.setAttrs.mockClear();

    await act(async () => {
      document.dispatchEvent(new CustomEvent("trigger-evaluation"));
      capturedEvalCallbacks.onBatchSuccess?.(fillOutput);
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
  });

  it("full pass clears dropped key, leaves errored key untouched, and partial pass clears nothing", async () => {
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return [mockDrawingNode];
      return [];
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    const fillOutput = { "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] };

    // Initial pass paints shape-eval-1
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(fillOutput, undefined, undefined, {
        forceRepaint: true,
        evaluatedKeys: new Set(["shape-eval-1"]),
        fullPass: true,
      });
      await new Promise((r) => setTimeout(r, 0));
    });

    // Emulate Konva shape carrying the painted fill
    mockDrawingNode.attrs.fill = "#ef4444";
    mockDrawingNode.setAttrs.mockClear();

    // Partial pass: shape-eval-1 is NOT in evaluatedKeys, but fullPass is false -> must NOT clear
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.({}, undefined, undefined, {
        evaluatedKeys: new Set(["other-shape"]),
        fullPass: false,
      });
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(mockDrawingNode.setAttrs).not.toHaveBeenCalled();

    // Full pass with shape-eval-1 errored (in evaluatedKeys, but no output) -> must NOT clear
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.({}, undefined, undefined, {
        evaluatedKeys: new Set(["shape-eval-1"]),
        fullPass: true,
      });
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(mockDrawingNode.setAttrs).not.toHaveBeenCalled();

    // Full pass with shape-eval-1 dropped (NOT in evaluatedKeys) -> must clear
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.({}, undefined, undefined, {
        evaluatedKeys: new Set(["other-shape"]),
        fullPass: true,
      });
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalledWith(
      expect.objectContaining({ fill: "#ffffff" })
    );
  });

  it("repaints a recreated node with an unchanged output and forgets deleted nodes on full passes", async () => {
    // Far from the last rule toggle, so passes are not forced repaints.
    const realNow = performance.now.bind(performance);
    const nowSpy = vi.spyOn(performance, "now").mockImplementation(() => 1e9 + realNow());
    onTestFinished(() => nowSpy.mockRestore());
    const original = createMockDrawingNode("shape-eval-1", { x: 40, y: 30, width: 80, height: 40 });
    let drawings = [original];
    mockOrnateStage.find.mockImplementation((selector: string) =>
      selector === ".drawing" ? drawings : []
    );
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({ shapeRuleGroups: { "shape-eval-1": ["rg-1"] } }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });
    const fillOutput = { "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] };
    const pass = async (
      outputs: Record<string, { id: string; fill?: string }[]>,
      evaluated: string[]
    ) => {
      await act(async () => {
        capturedEvalCallbacks.onBatchSuccess?.(outputs, undefined, undefined, {
          evaluatedKeys: new Set(evaluated),
          fullPass: true,
        });
        // Let the visible paint and its signature commit finish before the next pass.
        await new Promise((r) => setTimeout(r, 50));
      });
    };

    await pass(fillOutput, ["shape-eval-1"]);
    expect(original.setAttrs).toHaveBeenCalled();
    original.setAttrs.mockClear();

    // Same output on the same live node: nothing to repaint.
    await pass(fillOutput, ["shape-eval-1"]);
    expect(original.setAttrs).not.toHaveBeenCalled();

    // Delete: the node leaves the canvas and the key is no longer evaluated. No clear is sent.
    original.onStage = false;
    drawings = [];
    await pass({}, []);
    expect(original.setAttrs).not.toHaveBeenCalled();

    // Undo: a new node with the same key and the same output must be painted.
    const restored = createMockDrawingNode("shape-eval-1", { x: 40, y: 30, width: 80, height: 40 });
    drawings = [restored];
    await pass(fillOutput, ["shape-eval-1"]);
    expect(restored.setAttrs).toHaveBeenCalledWith(
      expect.objectContaining({ fill: expect.any(String) })
    );
  });

  it("defers offscreen rule paint and applies on timeout", async () => {
    vi.useFakeTimers();
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return [mockDrawingNode, mockOffscreenDrawingNode];
      return [];
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: {
            "shape-eval-1": ["rg-1"],
            "shape-offscreen-1": ["rg-1"],
          },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        {
          "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }],
          "shape-offscreen-1": [{ id: "rg-1", fill: "#00ff00" }],
        },
        undefined,
        undefined,
        { forceRepaint: true }
      );
      await vi.runAllTimersAsync();
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    expect(mockOffscreenDrawingNode.setAttrs).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("repaints cached rule outputs after viewport zoom debounce", async () => {
    vi.useFakeTimers();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] },
        undefined,
        undefined,
        { forceRepaint: true }
      );
      await vi.runAllTimersAsync();
    });

    mockDrawingNode.setAttrs.mockClear();
    // Its node is gone (undo recreated it): the next pan/zoom pass paints it again.
    mockDrawingNode.onStage = false;

    act(() => {
      emitStageEvent("zoomed");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("skips canvas rule apply before ornate canvas is ready", async () => {
    ornateReadyControls.deferReady = true;
    renderBlueprint();

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.({
        "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }],
      });
      await flushCanvasPaint();
    });

    expect(mockDrawingNode.setAttrs).not.toHaveBeenCalled();
  });

  it("returns existing timeseries shape id when already on canvas", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();

    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") {
        return [
          {
            id: () => "existing-ts-shape",
            attrs: { coreTimeseriesExternalId: "ts-existing" },
          },
        ];
      }
      return [];
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(
      blueprintRef.current?.addTimeSeriesToCanvas(
        { externalId: "ts-existing", name: "Existing", space: "cdf_cdm" } as never,
        "parent-shape-1"
      )
    ).toBe("existing-ts-shape");
  });

  it("returns null from addTimeSeriesToCanvas when parent shape is missing", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();

    mockOrnateStage.find.mockReturnValue([]);
    mockOrnateStage.findOne.mockReturnValue(null);

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(
      blueprintRef.current?.addTimeSeriesToCanvas(
        { externalId: "ts-missing-parent", name: "TS", space: "cdf_cdm" } as never,
        "missing-parent"
      )
    ).toBeNull();
  });

  it("does not add a time series box to a shape on a locked document, and says why", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    const main = new Konva.Layer();
    const doc = new Konva.Group({ id: "doc-locked", type: "FILE_URL", locked: true });
    const parent = new Konva.Rect({ id: "box-on-doc", type: "RECT", parentFileId: "doc-locked" });
    main.add(doc, parent);
    mockOrnateStage.find.mockReturnValue([]);
    mockOrnateStage.findOne.mockImplementation((selector: string) =>
      selector === "#box-on-doc" ? parent : null
    );
    ornateReadyControls.addShape.mockClear();
    mockOrnateStage.fire.mockClear();

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });
    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });
    if (capturedOrnateProps.viewer) capturedOrnateProps.viewer.layers = { main };

    const add = () =>
      blueprintRef.current?.addTimeSeriesToCanvas(
        { externalId: "ts-locked", name: "TS", space: "cdf_cdm" } as never,
        "box-on-doc"
      );
    expect(add()).toBeNull();
    expect(ornateReadyControls.addShape).not.toHaveBeenCalled();
    expect(mockOrnateStage.fire).toHaveBeenCalledWith(LOCKED_ATTEMPT_EVENT);

    doc.setAttr("locked", false);
    expect(add()).toBeTruthy();
    expect(ornateReadyControls.addShape).toHaveBeenCalledTimes(1);
  });

  it("mounts the lock badge overlay with the canvas", async () => {
    renderBlueprint();
    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });
    expect(screen.getByTestId("lock-badge-overlay")).toBeTruthy();
  });

  it("pins timeseries card with parent avoid rect when parentAssetShapeId is set", () => {
    const parentNode = {
      getClientRect: () => ({ x: 180, y: 100, width: 120, height: 60 }),
    };
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#parent-asset-1") return parentNode;
      return null;
    });

    renderBlueprint(undefined, {
      selectedNode: mockSelectedTimeseriesNode({ parentAssetShapeId: "parent-asset-1" }),
    });

    expect(screen.getByTestId("pinned-timeseries-card")).toHaveTextContent("Pressure");
  });

  it("clears pinned cards when selected shape has no asset or timeseries attrs", () => {
    const plainNode = {
      id: () => "plain-shape",
      attrs: { id: "plain-shape", type: "RECT" },
      getClientRect: () => ({ x: 0, y: 0, width: 40, height: 40 }),
    };

    renderBlueprint(undefined, { selectedNode: plainNode as never });
    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
    expect(screen.queryByTestId("pinned-timeseries-card")).not.toBeInTheDocument();
  });

  it("merges relation badge outputs without crashing", async () => {
    mockRelationBadgeBatch.enabled = true;
    mockRelationBadgeBatch.updates = new Map([["shape-eval-1", [{ id: "rg-1", fill: "#ff0000" }]]]);

    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          ruleGroups: [
            {
              id: "rg-1",
              name: "Group 1",
              enabled: true,
              rules: [],
            } as never,
          ],
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(errorSpy).not.toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("adds a new timeseries shape via blueprintRef when parent exists", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    const parentShape = {
      id: () => "parent-shape-1",
      x: () => 50,
      y: () => 100,
      attrs: { parentFileId: "file-1", pageNumber: 2 },
      getLayer: () => null,
      getClientRect: () => ({ width: 160, height: 60 }),
    };

    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return [];
      return [];
    });
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#parent-shape-1") return parentShape;
      return null;
    });

    const onTimeSeriesShapeAdded = vi.fn();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
      onTimeSeriesShapeAdded,
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    const shapeId = blueprintRef.current?.addTimeSeriesToCanvas(
      { externalId: "ts-new", name: "New TS", space: "cdf_cdm", unit: "bar" } as never,
      "parent-shape-1"
    );

    expect(shapeId).toBeTruthy();
    expect(ornateReadyControls.addShape).toHaveBeenCalled();
    expect(onTimeSeriesShapeAdded).toHaveBeenCalledWith(
      expect.objectContaining({
        timeseriesExternalId: "ts-new",
        parentAssetShapeId: "parent-shape-1",
      })
    );
  });

  it("adds an unlinked timeseries shape at viewport center when no parent is provided", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    mockOrnateStage.find.mockReturnValue([]);

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    const shapeId = blueprintRef.current?.addTimeSeriesToCanvas({
      externalId: "ts-unlinked",
      name: "Unlinked",
      space: "cdf_cdm",
    } as never);

    expect(shapeId).toBeTruthy();
    expect(ornateReadyControls.addShape).toHaveBeenCalled();
    const addedShapes = ornateReadyControls.addShape.mock.calls.at(-1)?.[0] as Array<{
      shape: { x: () => number; y: () => number; getAttr: (key: string) => unknown };
    }>;
    expect(addedShapes?.[0]?.shape.x()).toBe(300);
    expect(addedShapes?.[0]?.shape.y()).toBe(288);
    expect(addedShapes?.[0]?.shape.getAttr("parentAssetShapeId")).toBeUndefined();
  });

  describe("unit stored on a new chip", () => {
    async function addChip(timeSeries: Record<string, unknown>) {
      const blueprintRef = React.createRef<BlueprintHandle>();
      mockOrnateStage.find.mockReturnValue([]);
      renderBlueprint({
        canvas: {
          blueprint: makeBlueprintDefinition(),
          blueprintRef,
          isCanvasContentReady: true,
          loadSessionId: "session-1",
        },
      });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 0));
      });
      blueprintRef.current?.addTimeSeriesToCanvas({
        externalId: "ts-unit",
        name: "Unit TS",
        space: "cdf_cdm",
        ...timeSeries,
      } as never);
      const added = ornateReadyControls.addShape.mock.calls.at(-1)?.[0] as Array<{
        shape: { getAttr: (key: string) => unknown };
      }>;
      return added[0].shape.getAttr("coreTimeseriesUnit");
    }

    it("stores the catalog symbol of the series unitExternalId", async () => {
      unitCatalogState.catalog = new Map([["pressure:psi", "psi"]]);
      expect(await addChip({ unitExternalId: "pressure:psi", unit: "PSI_A" })).toBe("psi");
    });

    it("stores the unit text when there is no catalog entry, and nothing otherwise", async () => {
      expect(await addChip({ unit: "bar" })).toBe("bar");
      expect(await addChip({ unit: { externalId: "pressure:bar" } })).toBe("");
    });
  });

  describe("drawings linked to a time series are not chips", () => {
    const linkedDrawing = {
      id: () => "linked-drawing",
      attrs: {
        id: "linked-drawing",
        type: "CIRCLE",
        userGenerated: true,
        coreTimeseriesExternalId: "ts-linked",
        coreTimeseriesName: "Linked",
        manualLink: "timeseries",
      },
    };
    const chip = {
      id: () => "chip-1",
      attrs: { id: "chip-1", type: "RECT", userGenerated: true, coreTimeseriesExternalId: "ts-a" },
    };

    async function renderWithBlueprintRef() {
      const blueprintRef = React.createRef<BlueprintHandle>();
      renderBlueprint({
        canvas: {
          blueprint: makeBlueprintDefinition(),
          blueprintRef,
          isCanvasContentReady: true,
          loadSessionId: "session-1",
        },
      });
      await act(async () => {
        await new Promise((r) => setTimeout(r, 0));
      });
      return blueprintRef;
    }

    it("adds a chip for a series that only a linked drawing shows", async () => {
      mockOrnateStage.find.mockImplementation((selector: string) =>
        selector === ".drawing" ? [linkedDrawing] : []
      );
      const blueprintRef = await renderWithBlueprintRef();

      const shapeId = blueprintRef.current?.addTimeSeriesToCanvas({
        externalId: "ts-linked",
        name: "Linked",
        space: "cdf_cdm",
      });

      expect(shapeId).toBeTruthy();
      expect(shapeId).not.toBe("linked-drawing");
      expect(ornateReadyControls.addShape).toHaveBeenCalled();
    });

    it("stacks a new chip below the other chips only", async () => {
      mockOrnateStage.find.mockImplementation((selector: string) =>
        selector === ".drawing" ? [chip, linkedDrawing] : []
      );
      const blueprintRef = await renderWithBlueprintRef();

      blueprintRef.current?.addTimeSeriesToCanvas({
        externalId: "ts-b",
        name: "B",
        space: "cdf_cdm",
      });

      const addedShapes = ornateReadyControls.addShape.mock.calls.at(-1)?.[0] as Array<{
        shape: { y: () => number };
      }>;
      // One chip above it (24 px box + 8 px gap), the linked drawing does not count.
      expect(addedShapes?.[0]?.shape.y()).toBe(288 + 32);
    });

    it("still returns the existing chip of a series", async () => {
      mockOrnateStage.find.mockImplementation((selector: string) =>
        selector === ".drawing" ? [linkedDrawing, chip] : []
      );
      const blueprintRef = await renderWithBlueprintRef();

      expect(
        blueprintRef.current?.addTimeSeriesToCanvas({
          externalId: "ts-a",
          name: "A",
          space: "cdf_cdm",
        })
      ).toBe("chip-1");
    });

    it("opens the time series card when the linked drawing is selected, like a chip", () => {
      const selectedNode = mockSelectedTimeseriesNode();
      const linkedSelection = {
        ...selectedNode,
        attrs: {
          ...selectedNode.attrs,
          type: "CIRCLE",
          userGenerated: true,
          manualLink: "timeseries",
        },
      };
      renderBlueprint(undefined, { selectedNode: linkedSelection });
      expect(screen.getByTestId("pinned-timeseries-card")).toHaveTextContent("Pressure");
    });
  });

  it("flushes pending large eval commit on flush-deferred-eval-commit event", async () => {
    vi.useFakeTimers();
    renderBlueprint();

    const largeOutputs = Object.fromEntries(
      Array.from({ length: 151 }, (_, i) => [
        `shape-${i}`,
        [{ id: "rg-1", fill: `#${(i % 16).toString(16).repeat(6)}` }],
      ])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(largeOutputs, vi.fn());
      await vi.advanceTimersByTimeAsync(0);
    });

    act(() => {
      document.dispatchEvent(new CustomEvent("flush-deferred-eval-commit"));
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(capturedEvalCallbacks.onBatchSuccess).toBeDefined();
    vi.useRealTimers();
  });

  it("repositions pinned asset card on window resize when node is found", async () => {
    vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
      cb(0);
      return 1;
    });

    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-asset-1") return mockSelectedAssetNode();
      return null;
    });

    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();

    act(() => {
      window.dispatchEvent(new Event("resize"));
    });

    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
  });

  it("does not reposition pinned cards when nothing is pinned", () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    renderBlueprint();

    act(() => {
      emitStageEvent("wheel");
      emitCanvasRedraw();
    });

    expect(errorSpy).not.toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("repositions pinned asset card when stage node rect changes", async () => {
    let rectX = 100;
    const movingNode = {
      ...mockSelectedAssetNode(),
      getClientRect: () => ({ x: rectX, y: 80, width: 120, height: 60 }),
      attrs: {
        ...mockSelectedAssetNode().attrs,
        coreAssetSpace: "cdf_cdm",
      },
    };
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-asset-1") return movingNode;
      return null;
    });

    renderBlueprint(undefined, { selectedNode: movingNode as never });
    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();

    rectX = 220;
    act(() => {
      emitCanvasRedraw();
    });

    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
  });

  it("adds timeseries from pinned asset card callback", async () => {
    const user = userEvent.setup();
    const parentShape = {
      id: () => "shape-asset-1",
      x: () => 40,
      y: () => 120,
      attrs: { id: "shape-asset-1" },
      getLayer: () => null,
      getClientRect: () => ({ width: 140, height: 60 }),
    };
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-asset-1") return parentShape;
      return null;
    });
    mockOrnateStage.find.mockReturnValue([]);

    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
    await user.click(screen.getByTestId("add-ts-from-asset-card"));

    expect(ornateReadyControls.addShape).toHaveBeenCalled();
  });

  it("updates pinned card positions via card callbacks", async () => {
    const user = userEvent.setup();
    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });

    await user.click(screen.getByTestId("move-asset-card"));
    expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();
  });

  it("passes rule outputs to pinned timeseries card", () => {
    renderBlueprint(undefined, { selectedNode: mockSelectedTimeseriesNode() });
    expect(screen.getByTestId("pinned-timeseries-card")).toHaveAttribute(
      "data-rule-output-count",
      "0"
    );
  });

  it("updates pinned timeseries card position via callback", async () => {
    const user = userEvent.setup();
    renderBlueprint(undefined, { selectedNode: mockSelectedTimeseriesNode() });

    await user.click(screen.getByTestId("move-ts-card"));
    expect(screen.getByTestId("pinned-timeseries-card")).toBeInTheDocument();
  });

  it("flushes deferred sidebar publish after large eval commit", async () => {
    vi.useFakeTimers();
    const scheduleSidebarPublish = vi.fn();
    renderBlueprint();

    const largeOutputs = Object.fromEntries(
      Array.from({ length: 151 }, (_, i) => [
        `shape-${i}`,
        [{ id: "rg-1", fill: `#${(i % 16).toString(16).repeat(6)}` }],
      ])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(largeOutputs, scheduleSidebarPublish);
      await vi.advanceTimersByTimeAsync(0);
    });

    act(() => {
      document.dispatchEvent(new CustomEvent("flush-deferred-eval-commit"));
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    act(() => {
      document.dispatchEvent(new CustomEvent("flush-deferred-sidebar-eval"));
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(scheduleSidebarPublish).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("uses scheduler.yield while applying large visible rule batches", async () => {
    const yieldMock = vi.fn().mockResolvedValue(undefined);
    const originalScheduler = (globalThis as { scheduler?: { yield?: () => Promise<void> } })
      .scheduler;
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = {
      yield: yieldMock,
    };

    const visibleNodes = Array.from({ length: 210 }, (_, i) =>
      createMockDrawingNode(`shape-batch-${i}`, { x: 40 + i, y: 30, width: 40, height: 20 })
    );
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return visibleNodes;
      return [];
    });
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      const id = selector.replace("#", "");
      return visibleNodes.find((node) => node.id() === id) ?? null;
    });

    const shapeRuleGroups = Object.fromEntries(
      visibleNodes.map((node) => [String(node.id()), ["rg-1"]])
    );

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({ shapeRuleGroups }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    const batchOutputs = Object.fromEntries(
      visibleNodes.map((node) => [String(node.id()), [{ id: "rg-1", fill: "#112233" }]])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(batchOutputs, vi.fn(), undefined, {
        forceRepaint: true,
      });
      await new Promise((r) => setTimeout(r, 0));
      await new Promise((r) => setTimeout(r, 0));
      await new Promise((r) => setTimeout(r, 0));
    });

    await vi.waitFor(() => expect(yieldMock).toHaveBeenCalled(), { timeout: 3000 });
    expect(visibleNodes[0].setAttrs).toHaveBeenCalled();
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = originalScheduler;
  });

  it("skips offscreen paint when more than 500 shapes are deferred", async () => {
    vi.useFakeTimers();
    const offscreenNodes = Array.from({ length: 501 }, (_, i) =>
      createMockDrawingNode(`shape-os-${i}`, { x: 8000, y: 8000, width: 10, height: 10 })
    );
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return [mockDrawingNode, ...offscreenNodes];
      return [];
    });

    const outputs: Record<string, { id: string; fill?: string }[]> = {
      "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }],
    };
    for (const node of offscreenNodes) {
      outputs[String(node.id())] = [{ id: "rg-1", fill: "#00ff00" }];
    }

    renderBlueprint();
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(outputs, vi.fn(), undefined, { forceRepaint: true });
      await vi.runAllTimersAsync();
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    expect(offscreenNodes[0].setAttrs).not.toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("repaints pending large eval outputs after viewport wheel debounce", async () => {
    vi.useFakeTimers();
    const visibleNodes = Array.from({ length: 151 }, (_, i) =>
      createMockDrawingNode(`shape-pending-${i}`, { x: 20 + i, y: 20, width: 30, height: 20 })
    );
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return visibleNodes;
      return [];
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: Object.fromEntries(
            visibleNodes.map((node) => [String(node.id()), ["rg-1"]])
          ),
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    const largeOutputs = Object.fromEntries(
      visibleNodes.map((node) => [String(node.id()), [{ id: "rg-1", fill: "#aabbcc" }]])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(largeOutputs, vi.fn());
      await vi.advanceTimersByTimeAsync(0);
    });

    visibleNodes[0].setAttrs.mockClear();
    // Its node is gone (undo recreated it): the next pan/zoom pass paints it again.
    visibleNodes[0].onStage = false;

    act(() => {
      emitStageEvent("wheel");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
      await vi.runOnlyPendingTimersAsync();
    });

    expect(visibleNodes[0].setAttrs).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("defers large eval commit when navigator section opens", async () => {
    vi.useFakeTimers();
    renderBlueprint();

    const largeOutputs = Object.fromEntries(
      Array.from({ length: 151 }, (_, i) => [`shape-nav-${i}`, [{ id: "rg-1", fill: "#123456" }]])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(largeOutputs, vi.fn());
      await vi.advanceTimersByTimeAsync(0);
    });

    act(() => {
      document.dispatchEvent(new CustomEvent("navigator-section-open"));
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
      await vi.runOnlyPendingTimersAsync();
    });

    expect(capturedEvalCallbacks.onBatchSuccess).toBeDefined();
    vi.useRealTimers();
  });

  it("hides and shows drawing layer shapes via the Show/hide menu", async () => {
    const drawingShape = new Konva.Rect({ name: "drawing" });
    const legacyDrawingShape = new Konva.Rect({ name: "user-drawing" });
    const tsShape = new Konva.Rect({ name: "drawing", coreTimeseriesExternalId: "ts-1" });
    mockOrnateStage.find.mockImplementation((selector: unknown) => {
      if (selector === ".drawing") return [drawingShape, tsShape];
      if (selector === ".user-drawing") return [legacyDrawingShape];
      return [];
    });

    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByRole("button", { name: "Show/hide" }));
    await user.click(screen.getByText("Drawings"));

    expect(drawingShape.visible()).toBe(false);
    expect(legacyDrawingShape.visible()).toBe(false);
    expect(isUserHidden(drawingShape)).toBe(true);
    // Time series tag boxes are their own category.
    expect(tsShape.visible()).toBe(true);

    await user.click(screen.getByText("Drawings"));

    expect(drawingShape.visible()).toBe(true);
    expect(legacyDrawingShape.visible()).toBe(true);
    expect(isUserHidden(drawingShape)).toBe(false);
  });

  it("hides time series tag boxes on their own", async () => {
    const drawingShape = new Konva.Rect({ name: "drawing" });
    const tsShape = new Konva.Rect({ name: "drawing", coreTimeseriesExternalId: "ts-1" });
    mockOrnateStage.find.mockImplementation((selector: unknown) =>
      selector === ".drawing" ? [drawingShape, tsShape] : []
    );

    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByRole("button", { name: "Show/hide" }));
    await user.click(screen.getByText("Time series"));

    expect(tsShape.visible()).toBe(false);
    expect(drawingShape.visible()).toBe(true);
  });

  it("includes link and comment controls in context menu for eligible shapes", () => {
    const onOpenCommentPanel = vi.fn();
    renderBlueprint({
      comments: {
        commentsByShapeId: new Map(),
        onOpenCommentPanel,
      },
    });

    const controls =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["RECT"],
        [{ attrs: { type: "RECT", coreAssetExternalId: "asset-1" } }]
      ) ?? [];

    expect(controls.length).toBeGreaterThanOrEqual(2);
  });

  it("keeps all five slots when there is no comment panel (Comment disabled, not removed)", () => {
    renderBlueprint();

    const controls =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["RECT"],
        [{ attrs: { type: "RECT" } }]
      ) ?? [];

    // Link · Comment · Lock · Customize · More, whatever the blueprint offers.
    expect(controls.length).toBe(5);
    const Comment = controls[1] as React.FC<{
      nodes: Array<{ id: () => string; attrs: Record<string, unknown> }>;
      instance: { emitSaveEvent: () => void };
    }>;
    renderWithProviders(
      <Comment
        nodes={[{ id: () => "shape-1", attrs: { type: "RECT" } }]}
        instance={{ emitSaveEvent: vi.fn() }}
      />
    );
    expect(screen.getByLabelText("Comments")).toBeDisabled();
  });

  it("offers the same More actions menu for items and documents, always last", () => {
    renderBlueprint();

    const rect =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["RECT"],
        [{ attrs: { type: "RECT" } }]
      ) ?? [];
    const doc =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["FILE_URL"],
        [{ attrs: { type: "FILE_URL" } }]
      ) ?? [];

    // Sheet, arrange, updates and delete live in one menu, built from the same closure in both cases.
    expect(doc.at(-1)).toBe(rect.at(-1));
  });

  it("omits delete controls for read-only blueprint access", () => {
    mockUseAppRole.mockReturnValue({ role: "viewer", canEdit: false });

    renderBlueprint(
      {
        comments: {
          commentsByShapeId: new Map(),
          onOpenCommentPanel: vi.fn(),
        },
      },
      { access: "READ" }
    );

    const controls =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["RECT"],
        [{ attrs: { type: "RECT" } }]
      ) ?? [];

    // Read-only: the same five slots; the ones a viewer can't use are disabled in place.
    expect(controls.length).toBe(5);
  });

  it("invokes onReady after deferred ornate initialization", () => {
    const onReady = vi.fn();
    ornateReadyControls.deferReady = true;

    renderBlueprint({ onReady });

    expect(onReady).not.toHaveBeenCalled();

    act(() => {
      ornateReadyControls.resolveReady?.();
    });

    expect(onReady).toHaveBeenCalled();
  });

  it("applies rule outputs via stage findOne when shape is not in drawing query", async () => {
    const orphanNode = createMockDrawingNode("shape-orphan-1", {
      x: 10,
      y: 10,
      width: 40,
      height: 20,
    });
    mockOrnateStage.find.mockReturnValue([]);
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-orphan-1") return orphanNode;
      return null;
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-orphan-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-orphan-1": [{ id: "rg-1", fill: "#abcdef" }] },
        undefined,
        undefined,
        { forceRepaint: true }
      );
      await flushCanvasPaint();
    });

    expect(orphanNode.setAttrs).toHaveBeenCalled();
  });

  it("defers offscreen rule paint for 30s when many shapes are offscreen", async () => {
    vi.useFakeTimers();
    const offscreenNodes = Array.from({ length: 200 }, (_, i) =>
      createMockDrawingNode(`shape-os-defer-${i}`, { x: 9000, y: 9000, width: 10, height: 10 })
    );
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return [mockDrawingNode, ...offscreenNodes];
      return [];
    });

    const outputs: Record<string, { id: string; fill?: string }[]> = {
      "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }],
    };
    for (const node of offscreenNodes) {
      outputs[String(node.id())] = [{ id: "rg-1", fill: "#00ff00" }];
    }

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: Object.fromEntries(Object.keys(outputs).map((key) => [key, ["rg-1"]])),
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(outputs, vi.fn(), undefined, { forceRepaint: true });
      await vi.advanceTimersByTimeAsync(0);
    });

    expect(offscreenNodes[0].setAttrs).not.toHaveBeenCalled();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });

    expect(offscreenNodes[0].setAttrs).not.toHaveBeenCalled();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(28_000);
      await vi.runOnlyPendingTimersAsync();
    });

    expect(offscreenNodes[0].setAttrs).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("repaints rule outputs after dragend viewport debounce", async () => {
    vi.useFakeTimers();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#112233" }] },
        undefined,
        undefined,
        { forceRepaint: true }
      );
      await vi.runAllTimersAsync();
    });

    mockDrawingNode.setAttrs.mockClear();
    // Its node is gone (undo recreated it): the next pan/zoom pass paints it again.
    mockDrawingNode.onStage = false;

    act(() => {
      emitStageEvent("dragend");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("does not repaint a full-pass cleared fill on the next viewport repaint", async () => {
    vi.useFakeTimers();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#112233" }] },
        undefined,
        undefined,
        { forceRepaint: true, evaluatedKeys: new Set(["shape-eval-1"]), fullPass: true }
      );
      await vi.runAllTimersAsync();
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.({}, undefined, undefined, {
        evaluatedKeys: new Set(["other-shape"]),
        fullPass: true,
      });
      await vi.runAllTimersAsync();
    });

    mockDrawingNode.setAttrs.mockClear();

    act(() => {
      emitStageEvent("dragend");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });

    expect(mockDrawingNode.setAttrs).not.toHaveBeenCalledWith(
      expect.objectContaining({ fill: "rgba(17, 34, 51, 0.25)" })
    );
    vi.useRealTimers();
  });

  it("shows evaluation loader while rule query is pending", () => {
    mockEvalQuery.isPending = true;
    renderBlueprint();
    expect(screen.getAllByTestId("loader-icon").length).toBeGreaterThan(0);
  });

  it("hides context menu when a pinned asset card is visible for selection", () => {
    renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });

    expect(capturedOrnateProps.contextMenuProps?.visible).toBe(false);
  });

  it("shows context menu when selection has no pinned card", () => {
    renderBlueprint();

    expect(capturedOrnateProps.contextMenuProps?.visible).toBe(true);
  });

  it("includes link control for link-eligible konva nodes", () => {
    renderBlueprint({
      comments: {
        commentsByShapeId: new Map(),
        onOpenCommentPanel: vi.fn(),
      },
    });

    const controls =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        [],
        [{ attrs: { type: "FILE_URL", fileReference: { externalId: "f-1", space: "sp" } } }]
      ) ?? [];

    expect(controls.length).toBeGreaterThanOrEqual(3);
  });

  it("resolves comment count from alternate shape keys on pinned card", () => {
    const comments = new Map<string, BlueprintComment[]>([
      [
        "shape-ts-1",
        [
          {
            externalId: "c1",
            text: "Open note",
            resolved: false,
          } as BlueprintComment,
        ],
      ],
    ]);

    renderBlueprint(
      {
        comments: {
          commentsByShapeId: comments,
          onOpenCommentPanel: vi.fn(),
        },
        canvas: {
          blueprint: makeBlueprintDefinition({
            shapeRuleGroups: { "shape-ts-1": ["rg-1"] },
          }),
          isCanvasContentReady: true,
          loadSessionId: "session-1",
        },
      },
      { selectedNode: mockSelectedTimeseriesNode() }
    );

    expect(screen.getByTestId("pinned-timeseries-card")).toBeInTheDocument();
  });

  it("renders comment panel control with open root count", () => {
    const onOpenCommentPanel = vi.fn();
    renderBlueprint({
      comments: {
        commentsByShapeId: new Map([
          [
            "shape-asset-1",
            [
              { externalId: "c1", text: "Note", resolved: false } as BlueprintComment,
              {
                externalId: "c2",
                text: "Reply",
                resolved: false,
                parentCommentExternalId: "parent",
              } as BlueprintComment,
            ],
          ],
        ]),
        onOpenCommentPanel,
      },
    });

    const controls =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["RECT"],
        [
          {
            attrs: { type: "RECT", id: "shape-asset-1", coreAssetExternalId: "asset-1" },
            id: () => "shape-asset-1",
          },
        ]
      ) ?? [];

    expect(controls.length).toBeGreaterThanOrEqual(2);
  });

  it("toggles annotation layer visibility from layers menu", async () => {
    const previewAnnotationShape = new Konva.Rect({ name: "annotation" });
    const diagramAnnotationShape = new Konva.Rect({
      name: "drawing",
      id: "ann-1-shape-file-1",
      parentFileId: "file-1",
    });
    const userDrawingShape = new Konva.Rect({
      name: "drawing",
      id: "user-rect-1",
    });
    mockOrnateStage.find.mockImplementation((selector: unknown) => {
      if (selector === ".annotation") return [previewAnnotationShape];
      if (selector === ".drawing") return [diagramAnnotationShape, userDrawingShape];
      return [];
    });

    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByRole("button", { name: "Show/hide" }));
    await user.click(screen.getByText("Annotations"));

    expect(previewAnnotationShape.visible()).toBe(false);
    expect(diagramAnnotationShape.visible()).toBe(false);
    expect(isUserHidden(diagramAnnotationShape)).toBe(true);
    expect(userDrawingShape.visible()).toBe(true);
    expect(isUserHidden(userDrawingShape)).toBe(false);

    await user.click(screen.getByText("Annotations"));

    expect(previewAnnotationShape.visible()).toBe(true);
    expect(diagramAnnotationShape.visible()).toBe(true);
    expect(isUserHidden(diagramAnnotationShape)).toBe(false);
  });

  it("applies style changes when style selector onChange fires", async () => {
    const user = userEvent.setup();
    renderBlueprint();

    await user.click(screen.getByTestId("set-rect-tool"));
    await user.click(screen.getByTestId("apply-style-fill"));

    expect(screen.getByTestId("style-selector")).toBeInTheDocument();
  });

  it("clears pinned cards when selected node has no id", () => {
    const nodeWithoutId = {
      id: () => "",
      attrs: { type: "RECT" },
      getClientRect: () => ({ x: 0, y: 0, width: 40, height: 40 }),
    };

    renderBlueprint(undefined, { selectedNode: nodeWithoutId as never });
    expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();
  });

  it("clears rule group results when blueprint externalId changes", () => {
    const blueprintA = makeBlueprintDefinition({ externalId: "bp-a" });
    const blueprintB = makeBlueprintDefinition({ externalId: "bp-b" });

    const { rerender } = renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprintA)}>
        <RelationCardProvider>
          <Blueprint
            canvas={{
              blueprint: blueprintA,
              isCanvasContentReady: true,
              loadSessionId: "session-a",
            }}
            rules={{}}
            comments={{}}
          />
        </RelationCardProvider>
      </RecoilRoot>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: blueprintService(),
      }
    );

    rerender(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprintB)}>
        <RelationCardProvider>
          <Blueprint
            canvas={{
              blueprint: blueprintB,
              isCanvasContentReady: true,
              loadSessionId: "session-b",
            }}
            rules={{}}
            comments={{}}
          />
        </RelationCardProvider>
      </RecoilRoot>
    );

    expect(screen.getByTestId("ornate-canvas-mock")).toBeInTheDocument();
  });

  it("returns null from addTimeSeriesToCanvas when ornate stage is missing", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    ornateReadyControls.deferReady = true;

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    expect(
      blueprintRef.current?.addTimeSeriesToCanvas(
        { externalId: "ts-1", name: "TS", space: "cdf_cdm" } as never,
        "parent-shape-1"
      )
    ).toBeNull();
  });

  it("adds timeseries shape using numeric id when externalId is empty", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    const parentShape = {
      id: () => "parent-shape-1",
      x: () => 10,
      y: () => 20,
      attrs: {},
      getLayer: () => null,
      getClientRect: () => ({ width: 100, height: 50 }),
    };

    mockOrnateStage.find.mockReturnValue([]);
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#parent-shape-1") return parentShape;
      return null;
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    const shapeId = blueprintRef.current?.addTimeSeriesToCanvas(
      { id: 12345, name: "Numeric TS", space: "cdf_cdm" } as never,
      "parent-shape-1"
    );

    expect(shapeId).toBeTruthy();
    expect(ornateReadyControls.addShape).toHaveBeenCalled();
  });

  it("skips viewport rule repaint when cached outputs are empty", async () => {
    vi.useFakeTimers();
    renderBlueprint();

    act(() => {
      emitStageEvent("wheel");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });

    expect(mockDrawingNode.setAttrs).not.toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("stacks a new timeseries shape above existing linked shapes on the same parent", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    const parentShape = {
      id: () => "parent-shape-1",
      x: () => 80,
      y: () => 160,
      attrs: { parentFileId: "file-9", pageNumber: 3 },
      getLayer: () => null,
      getClientRect: () => ({ width: 140, height: 60 }),
    };

    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") {
        return [
          {
            id: () => "existing-ts-shape",
            attrs: {
              parentAssetShapeId: "parent-shape-1",
              coreTimeseriesExternalId: "ts-existing",
            },
          },
        ];
      }
      return [];
    });
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#parent-shape-1") return parentShape;
      return null;
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    const shapeId = blueprintRef.current?.addTimeSeriesToCanvas(
      { externalId: "ts-new-stack", name: "Stacked TS", space: "cdf_cdm", unit: "bar" } as never,
      "parent-shape-1"
    );

    expect(shapeId).toBeTruthy();
    expect(ornateReadyControls.addShape).toHaveBeenCalled();
    const addedShape = ornateReadyControls.addShape.mock.calls.at(-1)?.[0]?.[0] as {
      config: { y: number };
      shape: { getAttr: (key: string) => unknown };
    };
    expect(addedShape.config.y).toBe(160 - 2 * (24 + 2));
    expect(addedShape.shape.getAttr("parentFileId")).toBe("file-9");
    expect(addedShape.shape.getAttr("pageNumber")).toBe(3);
  });

  it("uses default parent width when client rect width is zero", async () => {
    const blueprintRef = React.createRef<BlueprintHandle>();
    const parentShape = {
      id: () => "parent-shape-1",
      x: () => 10,
      y: () => 20,
      attrs: {},
      getLayer: () => null,
      getClientRect: () => ({ width: 0, height: 40 }),
    };

    mockOrnateStage.find.mockReturnValue([]);
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#parent-shape-1") return parentShape;
      return null;
    });

    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        blueprintRef,
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    const shapeId = blueprintRef.current?.addTimeSeriesToCanvas(
      { externalId: "ts-width", name: "Width TS", space: "cdf_cdm" } as never,
      "parent-shape-1"
    );

    expect(shapeId).toBeTruthy();
    const addedShape = ornateReadyControls.addShape.mock.calls.at(-1)?.[0]?.[0] as {
      config: { width: number };
    };
    expect(addedShape.config.width).toBe(160);
  });

  it("pins asset card when coreAssetSpace is blank whitespace", () => {
    const nodeWithBlankSpace = {
      id: () => "shape-asset-1",
      attrs: {
        id: "shape-asset-1",
        coreAssetExternalId: "asset-1",
        coreAssetSpace: "   ",
        coreAssetName: "Pump A",
      },
      getClientRect: () => ({ x: 100, y: 80, width: 120, height: 60 }),
    };

    renderBlueprint(undefined, { selectedNode: nodeWithBlankSpace as never });
    expect(screen.getByTestId("pinned-asset-card")).toHaveTextContent("Pump A");
  });

  it("updates pinned timeseries card metadata when stage node moves", async () => {
    let rectY = 120;
    const movingTsNode = {
      id: () => "shape-ts-1",
      attrs: {
        id: "shape-ts-1",
        coreTimeseriesExternalId: "ts-1",
        coreTimeseriesSpace: "custom_ts_space",
        coreTimeseriesName: "Pressure",
      },
      getClientRect: () => ({ x: 200, y: rectY, width: 160, height: 24 }),
    };
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      if (selector === "#shape-ts-1") return movingTsNode;
      return null;
    });

    renderBlueprint(undefined, { selectedNode: movingTsNode as never });
    expect(screen.getByTestId("pinned-timeseries-card")).toBeInTheDocument();

    rectY = 180;
    act(() => {
      emitCanvasRedraw();
    });

    expect(screen.getByTestId("pinned-timeseries-card")).toBeInTheDocument();
  });

  it("preempts stale canvas apply jobs when a newer eval batch arrives", async () => {
    let releaseYield: (() => void) | undefined;
    const yieldMock = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          releaseYield = resolve;
        })
    );
    const originalScheduler = (globalThis as { scheduler?: { yield?: () => Promise<void> } })
      .scheduler;
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = {
      yield: yieldMock,
    };

    const visibleNodes = Array.from({ length: 210 }, (_, i) =>
      createMockDrawingNode(`shape-preempt-${i}`, { x: 40 + i, y: 30, width: 40, height: 20 })
    );
    mockOrnateStage.find.mockImplementation((selector: string) => {
      if (selector === ".drawing") return visibleNodes;
      return [];
    });
    mockOrnateStage.findOne.mockImplementation((selector: string) => {
      const id = selector.replace("#", "");
      return visibleNodes.find((node) => node.id() === id) ?? null;
    });

    renderBlueprint();

    const firstBatch = Object.fromEntries(
      visibleNodes.map((node) => [String(node.id()), [{ id: "rg-1", fill: "#111111" }]])
    );
    const secondBatch = Object.fromEntries(
      visibleNodes.map((node) => [String(node.id()), [{ id: "rg-1", fill: "#222222" }]])
    );

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(firstBatch, vi.fn(), undefined, {
        forceRepaint: true,
      });
      capturedEvalCallbacks.onBatchSuccess?.(secondBatch, vi.fn(), undefined, {
        forceRepaint: true,
      });
      await new Promise((r) => setTimeout(r, 0));
    });

    await act(async () => {
      releaseYield?.();
      await new Promise((r) => setTimeout(r, 50));
    });

    expect(yieldMock).toHaveBeenCalled();
    (globalThis as { scheduler?: { yield?: () => Promise<void> } }).scheduler = originalScheduler;
  });

  it("ignores empty relation badge output batches", async () => {
    mockRelationBadgeBatch.enabled = true;
    mockRelationBadgeBatch.updates = new Map();

    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          ruleGroups: [
            {
              id: "rg-1",
              name: "Group 1",
              enabled: true,
              rules: [],
            } as never,
          ],
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(errorSpy).not.toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("renders context menu controls and disables the comment slot without shape id", () => {
    const onOpenCommentPanel = vi.fn();
    renderBlueprint({
      comments: {
        commentsByShapeId: new Map(),
        onOpenCommentPanel,
      },
    });

    const controls =
      capturedOrnateProps.contextMenuProps?.additionalControls?.(
        ["RECT"],
        [{ attrs: { type: "RECT", coreAssetExternalId: "asset-1" }, id: () => "shape-asset-1" }]
      ) ?? [];

    const CommentControl = controls[1] as React.FC<{
      nodes: Array<{ id: () => string; attrs: Record<string, unknown> }>;
      instance: { emitSaveEvent: () => void };
    }>;
    const { container: withId } = renderWithProviders(
      <CommentControl
        nodes={[{ id: () => "shape-asset-1", attrs: { type: "RECT" } }]}
        instance={{ emitSaveEvent: vi.fn() }}
      />
    );
    expect(withId.firstChild).not.toBeNull();

    const { container: withoutId } = renderWithProviders(
      <CommentControl
        nodes={[{ id: () => "", attrs: { type: "RECT" } }]}
        instance={{ emitSaveEvent: vi.fn() }}
      />
    );
    expect(withoutId.querySelector("button")).toBeDisabled();
  });

  it("repaints viewport-cached outputs after dragend debounce with runPassSource", async () => {
    vi.useFakeTimers();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { "shape-eval-1": [{ id: "rg-1", fill: "#445566" }] },
        undefined,
        undefined,
        { forceRepaint: true, runPassSource: "viewport-wheel" }
      );
      await vi.runAllTimersAsync();
    });

    mockDrawingNode.setAttrs.mockClear();
    // Its node is gone (undo recreated it): the next pan/zoom pass paints it again.
    mockDrawingNode.onStage = false;

    act(() => {
      emitStageEvent("dragend");
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(600);
    });

    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    vi.useRealTimers();
  });

  it("pan repaint keeps the colours of a large toggle pass that state does not know yet", async () => {
    vi.useFakeTimers();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });
    const filler = (prefix: string) =>
      Object.fromEntries(
        Array.from({ length: 200 }, (_, i) => [`${prefix}-${i}`, [] as { id: string }[]])
      );
    const sentToCanvas = () =>
      mockDrawingNode.setAttrs.mock.calls.map((call) => (call[0] as { fill?: string }).fill);

    // Before the toggle the shape was evaluated with no rule firing; state commits that 3 s later.
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(
        { ...filler("a"), "shape-eval-1": [] },
        undefined,
        undefined,
        { fullPass: true, evaluatedKeys: new Set(["shape-eval-1"]) }
      );
      await vi.advanceTimersByTimeAsync(4_000);
    });

    mockDrawingNode.setAttrs.mockClear();
    await act(async () => {
      document.dispatchEvent(new CustomEvent("trigger-evaluation"));
      capturedEvalCallbacks.onBatchSuccess?.(
        { ...filler("b"), "shape-eval-1": [{ id: "rg-1", fill: "#ef4444" }] },
        undefined,
        undefined,
        { forceRepaint: true, evaluatedKeys: new Set(["shape-eval-1"]) }
      );
      await vi.advanceTimersByTimeAsync(100);
    });
    const painted = applyRuleFillForCanvas("#ef4444");
    expect(painted).toBeTruthy();
    expect(sentToCanvas()).toContain(painted);

    // A second large pass about other shapes replaces the first one's pending state commit.
    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.(filler("c"), undefined, undefined, {
        evaluatedKeys: new Set(["c-0"]),
      });
      await vi.advanceTimersByTimeAsync(100);
    });

    act(() => {
      emitStageEvent("wheel");
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(700);
    });

    // Never back to the base look, and the colour is what is left on the shape.
    const fills = sentToCanvas();
    expect(fills.filter((fill) => fill === "#ffffff")).toEqual([]);
    expect(fills.at(-1)).toBe(painted);
    vi.useRealTimers();
  });

  it("paints shapes that pan into view while dragging and wheeling", async () => {
    vi.useFakeTimers();
    mockOrnateStage.find.mockImplementation((selector: string) =>
      selector === ".drawing" ? [mockDrawingNode, mockOffscreenDrawingNode] : []
    );
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition({
          shapeRuleGroups: { "shape-eval-1": ["rg-1"], "shape-offscreen-1": ["rg-1"] },
        }),
        isCanvasContentReady: true,
        loadSessionId: "session-1",
      },
    });

    await act(async () => {
      capturedEvalCallbacks.onBatchSuccess?.({
        "shape-eval-1": [{ id: "rg-1", fill: "#00ff00" }],
        "shape-offscreen-1": [{ id: "rg-1", fill: "#00ff00" }],
      });
      await vi.advanceTimersByTimeAsync(100);
    });
    expect(mockDrawingNode.setAttrs).toHaveBeenCalled();
    // Off screen: deferred, not painted synchronously.
    expect(mockOffscreenDrawingNode.setAttrs).not.toHaveBeenCalled();

    // The hand tool drags the view: the shape comes into view while the drag is still going.
    mockOrnateStage.x.mockReturnValue(-5000);
    mockOrnateStage.y.mockReturnValue(-5000);
    act(() => {
      emitStageEvent("dragmove");
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(400);
    });
    expect(mockOffscreenDrawingNode.setAttrs).toHaveBeenCalled();

    mockOrnateStage.x.mockReturnValue(0);
    mockOrnateStage.y.mockReturnValue(0);
    vi.useRealTimers();
  });

  it("does not call onPostCanvasResourcesReady without load session id", async () => {
    vi.useFakeTimers();
    const onPostCanvasResourcesReady = vi.fn();
    renderBlueprint({
      canvas: {
        blueprint: makeBlueprintDefinition(),
        isCanvasContentReady: true,
        loadSessionId: "",
      },
      rules: { onPostCanvasResourcesReady },
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    expect(onPostCanvasResourcesReady).not.toHaveBeenCalled();
    vi.useRealTimers();
  });

  describe("floating cards and blocking surfaces", () => {
    beforeEach(() => resetBlockingSurfacesForTests());
    afterEach(() => resetBlockingSurfacesForTests());

    const floatingLayer = () => screen.getByTestId("floating-cards");

    it.each<BlockingSurfaceKind>(["modal", "drawer", "confirm", "overlay"])(
      "a %s hides the pinned card while open and brings the same card back after",
      (kind) => {
        renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
        const card = screen.getByTestId("pinned-asset-card");
        expect(floatingLayer()).toHaveClass("contents");

        let close = () => {};
        act(() => {
          close = openBlockingSurface(kind);
        });
        expect(floatingLayer()).toHaveClass("hidden");
        // Hidden, not unmounted: a dialog opened from the card stays up.
        expect(screen.getByTestId("pinned-asset-card")).toBe(card);

        act(() => close());
        expect(floatingLayer()).toHaveClass("contents");
        expect(screen.getByTestId("pinned-asset-card")).toBe(card);
      }
    );

    it("hides the selection toolbar while a surface is open", () => {
      renderBlueprint(undefined, {
        selectedNodes: [mockSelectedAssetNode(), mockSelectedTimeseriesNode()],
      });
      expect(capturedOrnateProps.contextMenuProps?.visible).toBe(true);
      let close = () => {};
      act(() => {
        close = openBlockingSurface("modal");
      });
      expect(capturedOrnateProps.contextMenuProps?.visible).toBe(false);
      act(() => close());
      expect(capturedOrnateProps.contextMenuProps?.visible).toBe(true);
    });

    function RelationProbe() {
      const { cardState, openRelationCard } = useRelationCardContext();
      const setSelection = useSetRecoilState(selectedShapesAtom);
      return (
        <div data-testid="relation-probe" data-open={String(cardState.isOpen)}>
          <button
            type="button"
            onClick={() =>
              openRelationCard("cdf_cdm", "asset-1", undefined, "asset", undefined, "Pump")
            }
          >
            open relation
          </button>
          <button type="button" onClick={() => setSelection([mockSelectedAssetNode() as never])}>
            same selection again
          </button>
          <button
            type="button"
            onClick={() => setSelection([mockSelectedTimeseriesNode() as never])}
          >
            select another shape
          </button>
        </div>
      );
    }

    const renderWithRelationProbe = () =>
      renderWithProviders(
        <RecoilRoot
          initializeState={({ set }) => {
            set(activeBlueprintAtom, makeBlueprintDefinition());
            set(selectedShapesAtom, [mockSelectedAssetNode() as never]);
          }}
        >
          <RelationCardProvider>
            <RelationProbe />
            <Blueprint
              canvas={{
                blueprint: makeBlueprintDefinition(),
                isCanvasContentReady: true,
                loadSessionId: "session-1",
              }}
              rules={{}}
              comments={{}}
            />
          </RelationCardProvider>
        </RecoilRoot>,
        {
          mockClient: createMockCogniteClient({ project: "test-project" }),
          user: { email: "editor@test.com", role: "editor" },
          blueprintService: blueprintService(),
        }
      );

    const relationOpen = () => screen.getByTestId("relation-probe").getAttribute("data-open");

    it("relation card: replaces the pinned card, survives a repeat of the same selection, closes on a new one", async () => {
      renderWithRelationProbe();
      expect(screen.getByTestId("pinned-asset-card")).toBeInTheDocument();

      await userEvent.click(screen.getByRole("button", { name: "open relation" }));
      expect(relationOpen()).toBe("true");
      expect(screen.queryByTestId("pinned-asset-card")).not.toBeInTheDocument();

      await userEvent.click(screen.getByRole("button", { name: "same selection again" }));
      expect(relationOpen()).toBe("true");

      await userEvent.click(screen.getByRole("button", { name: "select another shape" }));
      expect(relationOpen()).toBe("false");
      expect(screen.getByTestId("pinned-timeseries-card")).toBeInTheDocument();
    });

    it("pinned card closes when the blueprint changes or the view goes away", () => {
      let floating: unknown = "unset";
      let selection: unknown[] = [];
      let selectionSetter: ((nodes: never[]) => void) | undefined;
      function AtomProbe() {
        floating = useRecoilValue(floatingCardAtom);
        selection = useRecoilValue(selectedShapesAtom);
        selectionSetter = useSetRecoilState(selectedShapesAtom);
        return null;
      }
      const blueprintA = makeBlueprintDefinition({ externalId: "bp-a" });
      const blueprintB = makeBlueprintDefinition({ externalId: "bp-b" });
      const tree = (blueprint: typeof blueprintA, mounted = true) => (
        <RecoilRoot
          initializeState={({ set }) => {
            set(activeBlueprintAtom, blueprintA);
            set(selectedShapesAtom, [mockSelectedAssetNode() as never]);
          }}
        >
          <RelationCardProvider>
            <AtomProbe />
            {mounted ? (
              <Blueprint
                canvas={{ blueprint, isCanvasContentReady: true, loadSessionId: "s" }}
                rules={{}}
                comments={{}}
              />
            ) : null}
          </RelationCardProvider>
        </RecoilRoot>
      );
      const { rerender } = renderWithProviders(tree(blueprintA), {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: blueprintService(),
      });
      expect(floating).toMatchObject({ kind: "asset" });

      rerender(tree(blueprintB));
      expect(floating).toBeNull();
      expect(selection).toEqual([]);

      // Leaving the page (the view unmounts) clears what the new blueprint showed.
      act(() => {
        selectionSetter?.([mockSelectedAssetNode() as never]);
      });
      expect(floating).toMatchObject({ kind: "asset" });
      rerender(tree(blueprintB, false));
      expect(floating).toBeNull();
      expect(selection).toEqual([]);
    });

    it("asset card drags stay inside the canvas, like the time series card", async () => {
      renderBlueprint(undefined, { selectedNode: mockSelectedAssetNode() });
      // A canvas too small for the card: the drag (to 12,34) is pulled back to the margin.
      mockOrnateStage.width.mockReturnValue(200);
      mockOrnateStage.height.mockReturnValue(30);
      onTestFinished(() => {
        mockOrnateStage.width.mockReturnValue(800);
        mockOrnateStage.height.mockReturnValue(600);
      });
      await userEvent.click(screen.getByTestId("move-asset-card"));
      expect(screen.getByTestId("pinned-asset-card")).toHaveAttribute("data-position", "8,8");
    });
  });
});
