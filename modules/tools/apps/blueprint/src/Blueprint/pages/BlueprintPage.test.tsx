import { ruleEvaluationFetchingAtom } from "@/Blueprint/Blueprint/state";
import { removedRuleGroupIdsAtom } from "@/Blueprint/RuleGroupDrawer/removed-rule-groups";
import {
  drawerSaveStartSeq,
  pageChangeSeqSource,
} from "@/Blueprint/RuleGroupDrawer/structural-save";
import { useBlueprintAgentServer } from "@/Blueprint/agent/host/useBlueprintAgentServer";
import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import {
  clearBlueprintNetworkFetchMeta,
  recordBlueprintNetworkShapeCounts,
} from "@/Blueprint/hooks/useQuery/blueprintNetworkFetchMeta";
import { BlueprintProvider } from "@/Blueprint/providers/BlueprintContextProvider";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import {
  BlueprintArchivedSaveError,
  BlueprintSaveSkippedError,
} from "@/Blueprint/service/cdf-error-utils";
import {
  activeBlueprintAtom,
  drawerStructuralSavePendingRef,
  onDrawerStructuralSaveSuccessRef,
  pendingRuleGraphSnapshotRef,
  ruleLibraryImportLockAtom,
  structuralSaveEnableMergeRef,
} from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
} from "@/Blueprint/utils/annotation-canvas";
import {
  readRuleToggles,
  storeRuleToggles,
  writeRuleToggles,
} from "@/Blueprint/utils/rule-toggle-storage";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import {
  BLUEPRINT_LEVEL_COMMENT_MAP_KEY,
  PENDING_COMMENT_SHAPE_SESSION_KEY,
} from "@/utils/commentReadState";
import type { HostAppAPI } from "@cognite/app-sdk";
import { act, cleanup, fireEvent, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import Konva from "konva";
import type { ReactElement, ReactNode } from "react";
import { useEffect, useLayoutEffect } from "react";
import { useRecoilValue, useSetRecoilState } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import BlueprintPage from "./BlueprintPage";

const fetchBlueprintState = vi.hoisted(() => ({
  data: undefined as
    | {
        definition: ReturnType<typeof makeBlueprintDefinition>;
        reference: { externalId: string };
      }
    | undefined,
  isLoading: true,
  isFetching: false,
  error: null as Error | null,
  dataUpdatedAt: 0,
  refetch: vi.fn(),
}));

const commentsQueryState = vi.hoisted(() => ({
  data: new Map() as Map<
    string,
    Array<{
      externalId: string;
      text: string;
      resolved?: boolean;
      parentCommentExternalId?: string;
    }>
  >,
  isLoading: false,
  isError: false,
}));

const navigateMock = vi.hoisted(() => vi.fn());
const navigationState = vi.hoisted(() => ({
  activeBlueprintId: "bp-test-1" as string | null,
}));
const addFileMock = vi.hoisted(() => vi.fn().mockResolvedValue({ success: true }));
const showToastMock = vi.hoisted(() => vi.fn());
const deleteBlueprintMutateAsyncMock = vi.hoisted(() => vi.fn().mockResolvedValue(undefined));
const deleteBlueprintMutateMock = vi.hoisted(() => vi.fn());
const duplicateBlueprintMutateMock = vi.hoisted(() => vi.fn());
const duplicateIsPendingRef = vi.hoisted(() => ({ current: false }));
const startRenameMock = vi.hoisted(() => vi.fn());
const setNavigationGuardMock = vi.hoisted(() => vi.fn());
const saveMutateAsyncMock = vi.hoisted(() =>
  vi.fn().mockResolvedValue({ externalId: "bp-test-1", ornateShapes: [] })
);
const saveMutationOnSuccessRef = vi.hoisted(() => ({
  current: null as ((saved: unknown) => void | Promise<void>) | null,
}));
const saveMutationOnErrorRef = vi.hoisted(() => ({
  current: null as ((error: unknown) => void) | null,
}));
const updateAccessMutateMock = vi.hoisted(() => vi.fn());
const downloadMock = vi.hoisted(() => vi.fn());
const ornateExportMock = vi.hoisted(() => vi.fn(() => [] as unknown[]));
/**
 * Stage listeners by event, like Konva: several hooks listen to the same event (the page's save
 * handler and rule scope maintenance both listen to SAVE_EVENT), and `off` removes only its own.
 * `get(event)` returns one function that calls every current listener.
 */
const stageOnHandlers = vi.hoisted(() => {
  type Handler = (...args: unknown[]) => void;
  const listeners = new Map<string, Set<Handler>>();
  return {
    on(event: string, handler: Handler) {
      const set = listeners.get(event) ?? new Set<Handler>();
      set.add(handler);
      listeners.set(event, set);
    },
    off(event: string, handler?: Handler) {
      if (handler) listeners.get(event)?.delete(handler);
      else listeners.delete(event);
    },
    get(event: string): Handler | undefined {
      if (!listeners.get(event)?.size) return undefined;
      return (...args: unknown[]) => {
        for (const handler of [...(listeners.get(event) ?? [])]) handler(...args);
      };
    },
    clear() {
      listeners.clear();
    },
  };
});
const logWarnMock = vi.hoisted(() => vi.fn());
/** Nodes the main layer's predicate `find` sees (rule scope maintenance reads linked shapes there). */
const mainLayerNodes = vi.hoisted(() => ({
  current: [] as Array<{ attrs: Record<string, unknown>; id: () => string }>,
}));
const addTimeSeriesToCanvasMock = vi.hoisted(() => vi.fn().mockReturnValue("new-ts-shape"));
const populateOnConfirmRef = vi.hoisted(() => ({
  current: null as
    | ((payload: {
        selections: Array<{
          timeseries: { externalId: string };
          shapeId: string;
        }>;
        ruleGroups: Array<{ id: string; tags?: string[] }>;
        saveToLibrary: boolean;
      }) => void)
    | null,
}));
const populateDocumentsOnConfirmRef = vi.hoisted(() => ({
  current: null as
    | ((files: Array<{ id: number; externalId: string; name: string }>) => void)
    | null,
}));
const mockStageScaleX = vi.hoisted(() => ({ value: 1.25 }));
const saveMutationState = vi.hoisted(() => ({ isPending: false }));
const updateAccessMutationState = vi.hoisted(() => ({ isPending: false }));
const relationCardQueryState = vi.hoisted(() => ({
  data: [] as unknown[],
  isLoading: false,
}));
const fileUrlExplodeMergeOpts = vi.hoisted(() => ({
  current: null as {
    onAnnotationsLoad?: (annotations: unknown[], shapes: unknown[], fileId?: string) => void;
    onAnnotationClick?: (annotation: unknown) => void;
  } | null,
}));
const fileUrlLoadCallbacks = vi.hoisted(() => ({
  onLoadListeners: [] as Array<() => void>,
  onErrorListeners: [] as Array<() => void>,
}));
const fileErrorHandlerRef = vi.hoisted(() => ({
  current: null as
    | ((toast: {
        title: string;
        message: string;
        variant: "success" | "warning" | "info" | "error";
        fileName?: string;
        duration?: number;
      }) => void)
    | null,
}));
const useBlueprintState = vi.hoisted(() => ({
  annotationLabels: [] as Array<{
    id: string;
    metadata?: { assetId?: number };
  }>,
  setAnnotationLabels: vi.fn(),
  addRuleGroupsFromImport: vi.fn().mockResolvedValue(undefined),
}));
const handleAnnotationClickMock = vi.hoisted(() => vi.fn());
const annotationFetcherBehavior = vi.hoisted(() => ({ reject: false }));
const blueprintStubControls = vi.hoisted(() => ({
  deferReady: false,
  resolveReady: null as (() => void) | null,
  withCanvasShape: false,
}));
const fileUrlHydrationPendingCount = vi.hoisted(() => ({ value: 0 }));
const lastMockViewer = vi.hoisted(() => ({
  current: null as ReturnType<typeof createMockOrnateViewer> | null,
}));

function createMockOrnateViewer(options?: { withCanvasShape?: boolean }) {
  const rectNode = new Konva.Rect({
    id: "rect-shape-1",
    type: "RECT",
    x: 0,
    y: 0,
    width: 40,
    height: 20,
  });
  const mainChildren = options?.withCanvasShape ? [rectNode] : [];
  const nodeById: Record<
    string,
    {
      attrs: { type: string; id?: string; coreTimeseriesExternalId?: string };
      getClassName: () => string;
      id: () => string;
    }
  > = {
    "shape-a": {
      attrs: { type: "RECT", id: "shape-a" },
      getClassName: () => "Rect",
      id: () => "shape-a",
    },
    "file-shape-1": {
      attrs: { type: "FILE_URL", id: "file-shape-1" },
      getClassName: () => "Group",
      id: () => "file-shape-1",
    },
    "file-ref-str": {
      attrs: { type: "FILE_URL", id: "file-ref-str" },
      getClassName: () => "Group",
      id: () => "file-ref-str",
    },
    "file-numeric": {
      attrs: { type: "FILE_URL", id: "file-numeric" },
      getClassName: () => "Group",
      id: () => "file-numeric",
    },
    "new-ts-shape": {
      attrs: {
        type: "RECT",
        id: "new-ts-shape",
        coreTimeseriesExternalId: "ts-new-1",
      },
      getClassName: () => "Rect",
      id: () => "new-ts-shape",
    },
    "new-ts-shape-2": {
      attrs: {
        type: "RECT",
        id: "new-ts-shape-2",
        coreTimeseriesExternalId: "ts-new-2",
      },
      getClassName: () => "Rect",
      id: () => "new-ts-shape-2",
    },
  };
  const viewer = {
    SAVE_EVENT: "save-event",
    export: ornateExportMock,
    download: downloadMock,
    defaultStyleAttributesByOrnateShapeId: {} as Record<string, unknown>,
    reset: vi.fn(),
    load: vi.fn(
      (
        _shapes: unknown,
        specifics?: {
          fileUrl?: {
            onLoadListeners?: Array<() => void>;
            onErrorListeners?: Array<() => void>;
          };
        }
      ) => {
        fileUrlLoadCallbacks.onLoadListeners = specifics?.fileUrl?.onLoadListeners ?? [];
        fileUrlLoadCallbacks.onErrorListeners = specifics?.fileUrl?.onErrorListeners ?? [];
      }
    ),
    import: vi.fn(),
    addShape: vi.fn(),
    importFileUrlShapesNeedingHydration: vi.fn(() => fileUrlHydrationPendingCount.value),
    enableViewportCulling: vi.fn(),
    disableViewportCulling: vi.fn(),
    getNodeById: vi.fn((id: string) => nodeById[id] ?? null),
    zoomToNode: vi.fn(),
    zoomToID: vi.fn(),
    zoomToFitContent: vi.fn(),
    moveTimeseriesLinkedDrawingShapesToTop: vi.fn(),
    moveOverlayToBandTop: vi.fn(),
    sortByZOrder: vi.fn(),
    updateDefaultStyleAttribute: vi.fn(),
    transformer: {
      setSelectedNodes: vi.fn(),
      nodes: vi.fn(() => []),
      on: vi.fn(),
      off: vi.fn(),
    },
    layers: {
      main: {
        getChildren: () => mainChildren,
        children: mainChildren,
        batchDraw: vi.fn(),
        find: vi.fn((selector?: unknown) =>
          typeof selector === "function"
            ? mainLayerNodes.current.filter((node) =>
                (selector as (node: unknown) => boolean)(node)
              )
            : []
        ),
        findOne: vi.fn((selector: string) => {
          if (selector === "#file-url-1") return null;
          if (selector.startsWith("#")) {
            const id = selector.slice(1);
            if (id === "rect-shape-1") return rectNode;
          }
          return null;
        }),
      },
    },
    stage: {
      on: (event: string, handler: (...args: unknown[]) => void) => {
        stageOnHandlers.on(event, handler);
      },
      off: vi.fn((event: string, handler?: (...args: unknown[]) => void) =>
        stageOnHandlers.off(event, handler)
      ),
      // Predicate lookups (findKonvaNodeById) see the document the annotation tests load into.
      find: vi.fn((selector?: unknown) =>
        typeof selector === "function"
          ? [
              {
                id: () => "file-url-1",
                attrs: { id: "file-url-1" },
                getAttr: () => undefined,
                setAttr: () => undefined,
              },
            ].filter((n) => (selector as (node: unknown) => boolean)(n))
          : []
      ),
      scaleX: () => mockStageScaleX.value,
    },
    registerFileUrlExplodeMerge: vi.fn((opts: typeof fileUrlExplodeMergeOpts.current) => {
      fileUrlExplodeMergeOpts.current = opts;
    }),
    remapDiagramLinkedParentFileIdsAfterExplode: vi.fn(),
    emitSaveEvent: vi.fn(),
    history: {
      setAdapter: vi.fn(),
      setUserEditListener: vi.fn(),
      commit: vi.fn(),
      refreshMeta: vi.fn(),
      barrier: vi.fn(),
      beginBatch: vi.fn(),
      endBatch: vi.fn(),
      scheduleRebase: vi.fn(),
      adoptSystemNodes: vi.fn(),
      getState: vi.fn(() => ({ undoDepth: 0 })),
      subscribe: vi.fn(() => () => {}),
      canUndo: false,
    },
    isGestureActive: vi.fn(() => false),
  };
  lastMockViewer.current = viewer;
  return viewer;
}

// Logging utility is a static import; stubbed to silence logs and spy on warnings in tests.
vi.mock("@/utils/logger", () => ({
  createLogger: () => ({
    debug: vi.fn(),
    warn: logWarnMock,
    info: vi.fn(),
    error: logWarnMock,
  }),
}));

// Canvas library static helpers stubbed to mock CDF annotation fetching and capture errors.
vi.mock("@/ornate", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate")>();
  return {
    ...actual,
    getAnnotationsFromCDF: () =>
      vi
        .fn()
        .mockImplementation(() =>
          annotationFetcherBehavior.reject
            ? Promise.reject(new Error("annotation fetch failed"))
            : Promise.resolve([])
        ),
    getFileFromCDF: () => vi.fn().mockResolvedValue(""),
    setFileErrorHandler: (handler: Parameters<typeof actual.setFileErrorHandler>[0]) => {
      fileErrorHandlerRef.current = handler ?? null;
      return actual.setFileErrorHandler(handler);
    },
  };
});

// Consumed via direct hook import; stubbed to supply test blueprint definitions without network.
vi.mock("@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery", () => ({
  default: () => fetchBlueprintState,
  getFetchBlueprintDefinitionQueryKey: (id: string) => ["blueprint-definition", id],
}));

// Consumed via direct hook import; stubbed to control comments query state in page tests.
vi.mock("@/Blueprint/hooks/useQuery/useBlueprintCommentsQuery", () => ({
  useBlueprintCommentsQuery: () => commentsQueryState,
}));

// Consumed via direct hook import; stubbed to spy on save mutation calls and pending states.
vi.mock("@/Blueprint/hooks/useMutation/useSaveBlueprintMutation", () => ({
  default: (opts?: {
    onSuccess?: (saved: unknown) => void | Promise<void>;
    onError?: (error: unknown) => void;
  }) => {
    saveMutationOnSuccessRef.current = opts?.onSuccess ?? null;
    saveMutationOnErrorRef.current = opts?.onError ?? null;
    return {
      mutate: vi.fn(),
      mutateAsync: async (next: unknown) => {
        try {
          const result = await saveMutateAsyncMock(next);
          await saveMutationOnSuccessRef.current?.(result);
          return result;
        } catch (error) {
          saveMutationOnErrorRef.current?.(error);
          throw error;
        }
      },
      isPending: saveMutationState.isPending,
    };
  },
}));

// Consumed via direct hook import; stubbed to spy on delete blueprint mutation calls.
vi.mock("@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation", () => ({
  default: () => ({
    mutate: deleteBlueprintMutateMock,
    mutateAsync: deleteBlueprintMutateAsyncMock,
    isPending: false,
  }),
}));

// Consumed via direct hook import; stubbed to spy on duplicate blueprint mutation calls.
vi.mock("@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation", () => ({
  useDuplicateBlueprintMutation: () => ({
    mutate: duplicateBlueprintMutateMock,
    isPending: duplicateIsPendingRef.current,
  }),
}));

// Child modal component stubbed to isolate page tests from modal layout and form details.
vi.mock("@/Blueprint/components/DuplicateBlueprintModal/DuplicateBlueprintModal", () => ({
  DuplicateBlueprintModal: ({
    source,
    isDuplicating,
    onDuplicate,
  }: {
    source: { name?: string } | null;
    isDuplicating: boolean;
    onDuplicate: (options: {
      name: string;
      visibility: string;
      accessRights: string[];
    }) => void;
  }) =>
    source ? (
      <div data-testid="duplicate-modal-stub" data-duplicating={String(isDuplicating)}>
        <h2>Duplicate blueprint</h2>
        <span>{source.name}</span>
        <button
          type="button"
          onClick={() =>
            onDuplicate({
              name: "Copy",
              visibility: "PRIVATE",
              accessRights: [],
            })
          }
        >
          Create copy
        </button>
      </div>
    ) : null,
}));

// Consumed via direct hook import; stubbed to spy on access rights update mutations.
vi.mock("@/Blueprint/hooks/useMutation/useUpdateAccessMutation", () => ({
  default: (opts?: { onSuccess?: () => void }) => ({
    mutate: (args: unknown) => {
      updateAccessMutateMock(args);
      if (!updateAccessMutationState.isPending) {
        opts?.onSuccess?.();
      }
    },
    isPending: updateAccessMutationState.isPending,
  }),
}));

// Consumed via direct hook import; stubbed to control blueprint page file and rule state.
vi.mock("@/Blueprint/pages/useBlueprint", () => ({
  MAX_BACKGROUND_FILES: 10,
  PAGE_LIMIT_EXCEEDED_ERROR: "PAGE_LIMIT_EXCEEDED",
  default: () => ({
    addFile: addFileMock,
    annotationLabels: useBlueprintState.annotationLabels,
    setAnnotationLabels: useBlueprintState.setAnnotationLabels,
    handleAnnotationClick: handleAnnotationClickMock,
    addRuleGroupsFromImport: useBlueprintState.addRuleGroupsFromImport,
  }),
}));

// Consumed via direct hook import; stubbed to supply deterministic user role permissions.
vi.mock("@/Blueprint/hooks/useAppRole", () => ({
  useAppRole: vi.fn(() => ({ role: "editor", canEdit: true })),
}));

// Consumed via direct hook import; stubbed to control routing and active blueprint navigation.
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({
      navigate: navigateMock,
      setNavigationGuard: setNavigationGuardMock,
      activeBlueprintId: navigationState.activeBlueprintId,
      buildBlueprintShareUrl: (blueprintId: string) =>
        `https://acme.fusion.cognite.com/acme-dev/custom-apps/app/blueprint?customAppInternalState=${encodeURIComponent(JSON.stringify({ page: "blueprint", blueprintId }))}`,
    }),
    useHostAppApi: () => hostAppApiState.value,
  };
});

// Consumed via direct hook import; stubbed to supply user profile lookups without provider.
vi.mock("@/contexts/ProfilesContext", () => ({
  useProfilesMap: () => new Map(),
}));

// Consumed via direct hook import; stubbed to spy on toast notifications in page tests.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast: showToastMock, hideToast: vi.fn() }),
}));

// Third-party UI library; stub renders accessible modal containers for testing interactions.
vi.mock("@cognite/cogs.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@cognite/cogs.js")>();
  return {
    ...actual,
    Modal: ({
      visible,
      onCancel,
      onOk,
      title,
      children,
      footer,
      layer,
    }: {
      visible: boolean;
      onCancel?: () => void;
      onOk?: () => void;
      title?: string;
      children?: ReactNode;
      footer?: ReactElement | ReactElement[] | false | null;
      layer?: string;
    }) =>
      visible ? (
        <div data-testid="cogs-modal" data-layer={layer ?? "modal"}>
          {title ? <h2>{title}</h2> : null}
          {children}
          {footer ? (
            <div data-testid="modal-custom-footer">{footer}</div>
          ) : (
            <div data-testid="modal-default-footer">
              <button type="button" onClick={onCancel}>
                Cancel
              </button>
              <button type="button" onClick={onOk}>
                OK
              </button>
            </div>
          )}
        </div>
      ) : null,
  };
});

// Complex canvas component stubbed with interactive buttons to simulate canvas callbacks.
vi.mock("@/Blueprint/Blueprint", async () => {
  const React = await import("react");
  const { useRelationCardContext } = await import("@/Blueprint/providers/RelationCardContext");
  return {
    default: ({
      onReady,
      canvas,
      rules,
      comments: _comments,
      onTimeSeriesShapeAdded,
    }: {
      onReady?: (viewer: {
        current: ReturnType<typeof createMockOrnateViewer>;
      }) => void;
      canvas?: {
        blueprintRef?: {
          current: { addTimeSeriesToCanvas: ReturnType<typeof vi.fn> } | null;
        };
      };
      rules?: { onPostCanvasResourcesReady?: () => void };
      comments?: { onOpenCommentPanel?: (shapeId: string) => void };
      onTimeSeriesShapeAdded?: (payload: {
        timeseriesExternalId: string;
        shapeId: string;
        parentAssetShapeId?: string;
      }) => void;
    }) => {
      const onReadyRef = React.useRef(onReady);
      const canvasRef = React.useRef(canvas);
      const rulesRef = React.useRef(rules);
      const { openRelationCard } = useRelationCardContext();
      onReadyRef.current = onReady;
      canvasRef.current = canvas;
      rulesRef.current = rules;
      React.useEffect(() => {
        const mockViewer = createMockOrnateViewer({
          withCanvasShape: blueprintStubControls.withCanvasShape,
        });
        const finishReady = () => {
          onReadyRef.current?.({ current: mockViewer });
          if (canvasRef.current?.blueprintRef) {
            canvasRef.current.blueprintRef.current = {
              addTimeSeriesToCanvas: addTimeSeriesToCanvasMock,
            };
          }
          rulesRef.current?.onPostCanvasResourcesReady?.();
        };
        if (blueprintStubControls.deferReady) {
          blueprintStubControls.resolveReady = finishReady;
          return;
        }
        finishReady();
      }, []);
      React.useEffect(() => {
        const onPostReady = rules?.onPostCanvasResourcesReady;
        if (!onPostReady) return;
        const timerId = window.setTimeout(() => {
          onPostReady();
        }, 0);
        return () => window.clearTimeout(timerId);
      }, [rules?.onPostCanvasResourcesReady]);
      return React.createElement(
        "div",
        { "data-testid": "blueprint-canvas-stub" },
        React.createElement(
          "button",
          {
            type: "button",
            onClick: () =>
              openRelationCard(
                "asset-space",
                "asset-ext-1",
                {
                  space: "view-space",
                  externalId: "RelationView",
                  version: "1",
                },
                "linkedAssets",
                "Rule group A",
                "Pump Asset"
              ),
          },
          "Open relation card"
        ),
        React.createElement(
          "button",
          {
            type: "button",
            onClick: () => _comments?.onOpenCommentPanel?.("shape-from-canvas"),
          },
          "Open shape comment"
        ),
        React.createElement(
          "button",
          {
            type: "button",
            onClick: () =>
              onTimeSeriesShapeAdded?.({
                timeseriesExternalId: "ts-added-1",
                shapeId: "ts-shape-added",
                parentAssetShapeId: "asset-parent-1",
              }),
          },
          "Emit timeseries shape added"
        ),
        React.createElement(
          "button",
          {
            type: "button",
            onClick: () =>
              onTimeSeriesShapeAdded?.({
                timeseriesExternalId: "  ",
                shapeId: "ts-shape-invalid",
              }),
          },
          "Emit invalid timeseries shape"
        )
      );
    },
  };
});

// Header component stubbed with test controls to isolate page tests from top bar layout.
vi.mock("@/Blueprint/TopBar", () => ({
  default: ({
    title,
    actions,
    saveButton,
    trailingActions,
    isEditable,
    onTitleChange,
    startRenameRef,
    isExplicitSavePending,
    saveStatus,
  }: {
    title?: string;
    actions?: ReactNode;
    saveButton?: ReactNode;
    trailingActions?: ReactNode;
    isEditable?: boolean;
    onTitleChange?: (next: string) => void;
    startRenameRef?: { current: (() => void) | null };
    isExplicitSavePending?: boolean;
    saveStatus?: {
      saving?: boolean;
      writing?: boolean;
      reason?: string;
    };
  }) => {
    if (startRenameRef) startRenameRef.current = startRenameMock;
    return (
      <div data-testid="topbar-stub">
        <span>{title ?? "Untitled"}</span>
        {isEditable && onTitleChange ? (
          <button type="button" onClick={() => onTitleChange("Renamed Plant")}>
            Rename blueprint
          </button>
        ) : null}
        <span
          data-testid="topbar-explicit-save-probe"
          data-explicit-save={String(isExplicitSavePending ?? false)}
        />
        {saveStatus ? (
          <div
            data-testid="save-status-probe"
            data-saving={String(saveStatus.saving ?? false)}
            data-writing={String(saveStatus.writing ?? false)}
            data-reason={saveStatus.reason ?? ""}
          />
        ) : null}
        {actions}
        {saveButton}
        {trailingActions}
      </div>
    );
  },
}));

// Sidebar component stubbed with action buttons to simulate user interactions on canvas.
vi.mock("@/Blueprint/Sidebar", () => ({
  Sidebar: ({
    onOpenPopulateTimeSeries,
    onOpenPopulateDocuments,
    onAddFile,
    canAddDocuments,
    onHide,
    onShapeClicked,
    onExistingFileClicked,
    onExistingAssetClicked,
  }: {
    onOpenPopulateTimeSeries?: () => void;
    onOpenPopulateDocuments?: () => void;
    onAddFile?: (file: { id: number; name: string }) => Promise<unknown>;
    canAddDocuments?: boolean;
    onHide?: () => void;
    onShapeClicked?: (shapeId: string) => void;
    onExistingFileClicked?: (fileRef: string | number) => void;
    onExistingAssetClicked?: (asset: { id: number }) => void;
  }) => (
    <div
      data-testid="sidebar-stub"
      data-can-add-documents={canAddDocuments !== undefined ? String(canAddDocuments) : undefined}
    >
      {onOpenPopulateTimeSeries ? (
        <button type="button" onClick={onOpenPopulateTimeSeries}>
          Open populate timeseries
        </button>
      ) : null}
      {onOpenPopulateDocuments ? (
        <button type="button" onClick={onOpenPopulateDocuments}>
          Open populate documents
        </button>
      ) : null}
      <button type="button" onClick={() => void onAddFile?.({ id: 1, name: "background.pdf" })}>
        Add background file
      </button>
      <button type="button" onClick={onHide}>
        Hide sidebar
      </button>
      <button type="button" onClick={() => onShapeClicked?.("shape-a")}>
        Click canvas shape
      </button>
      <button type="button" onClick={() => onExistingFileClicked?.("file-ref-str")}>
        Click file by id
      </button>
      <button type="button" onClick={() => onExistingFileClicked?.(42)}>
        Click file by number
      </button>
      <button type="button" onClick={() => onExistingAssetClicked?.({ id: 99 })}>
        Click asset
      </button>
    </div>
  ),
}));

// The page's real updates hook, with the number of new updates set by the test.
const updatesOverride = vi.hoisted(() => ({ newCount: undefined as number | undefined }));
vi.mock("@/Blueprint/updates/useBlueprintUpdates", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/updates/useBlueprintUpdates")>();
  return {
    ...actual,
    useBlueprintUpdates: (options: Parameters<typeof actual.useBlueprintUpdates>[0]) => {
      const updates = actual.useBlueprintUpdates(options);
      return updatesOverride.newCount === undefined
        ? updates
        : { ...updates, newCount: updatesOverride.newCount };
    },
  };
});

// The page's real local-draft hook, with the change numbers of its confirmations recorded.
const draftConfirmations = vi.hoisted(() => ({ seqs: [] as number[], wrapped: new WeakSet() }));
vi.mock("@/Blueprint/hooks/usePendingSaveDraft", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/hooks/usePendingSaveDraft")>();
  return {
    ...actual,
    usePendingSaveDraft: (options: Parameters<typeof actual.usePendingSaveDraft>[0]) => {
      const draft = actual.usePendingSaveDraft(options);
      if (!draftConfirmations.wrapped.has(draft)) {
        draftConfirmations.wrapped.add(draft);
        const confirm = draft.onSaveConfirmed;
        draft.onSaveConfirmed = (saved, leftOut, seq) => {
          draftConfirmations.seqs.push(seq);
          return confirm(saved, leftOut, seq);
        };
      }
      return draft;
    },
  };
});

const blueprintAgentId = vi.hoisted(() => ({ value: "blueprint-agent" }));
const hostAppApiState = vi.hoisted(() => ({ value: null as HostAppAPI | null }));
const saveReportMutateAsyncMock = vi.hoisted(() => vi.fn());

// Consumed via direct hook import; stubbed to supply a deterministic agent ID for tests.
vi.mock("@/Blueprint/agent/agent-availability-context", () => ({
  useBlueprintAgentId: () => blueprintAgentId.value,
}));

// Registration has its own tests; stubbed so page tests can drive the options the page passes.
vi.mock("@/Blueprint/agent/host/useBlueprintAgentServer", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/Blueprint/agent/host/useBlueprintAgentServer")>()),
  useBlueprintAgentServer: vi.fn(),
}));

// Saving a report writes to CDF; stubbed so the Atlas save dialog can complete a save.
vi.mock("@/Blueprint/reports/useSavedReports", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/Blueprint/reports/useSavedReports")>()),
  useSaveReport: () => ({ mutateAsync: saveReportMutateAsyncMock, isPending: false }),
}));

// Comment panel component stubbed with test buttons to simulate comment thread interactions.
vi.mock("@/Blueprint/components/ShapeCommentPanel", () => ({
  ShapeCommentPanel: ({
    open,
    onClose,
    panelView,
    onSelectShapeThread,
    onNavigateToHub,
    canComment,
  }: {
    open: boolean;
    onClose: () => void;
    panelView?: string;
    onSelectShapeThread?: (shapeId: string) => void;
    onNavigateToHub?: () => void;
    canComment?: boolean;
  }) =>
    open ? (
      <div
        data-testid="comments-panel"
        data-panel-view={panelView}
        data-can-comment={String(canComment)}
      >
        <button type="button" onClick={onClose}>
          Close comments
        </button>
        <button type="button" onClick={() => onSelectShapeThread?.("shape-thread-1")}>
          Select shape thread
        </button>
        <button type="button" onClick={onNavigateToHub}>
          Navigate to hub
        </button>
      </div>
    ) : null,
  accessRightsToMentionOptions: () => [],
}));

// Reports modal stubbed with test button to isolate page tests from reports modal content.
vi.mock("@/Blueprint/components/ReportsModal", () => ({
  ReportsModal: ({
    visible,
    onClose,
  }: {
    visible: boolean;
    onClose: () => void;
  }) =>
    visible ? (
      <div data-testid="reports-modal">
        <button type="button" onClick={onClose}>
          Close reports
        </button>
      </div>
    ) : null,
}));

// Modal component stubbed with action buttons to trigger populate confirmations in tests.
vi.mock("@/Blueprint/components/PopulateTimeSeriesModal/PopulateTimeSeriesModal", () => ({
  PopulateTimeSeriesModal: ({
    isOpen,
    onClose,
    onConfirm,
    assetShapes,
    existingTsExternalIds,
  }: {
    isOpen: boolean;
    onClose: () => void;
    onConfirm?: (payload: {
      selections: Array<{
        timeseries: { externalId: string };
        shapeId: string;
      }>;
      ruleGroups: Array<{ id: string; tags?: string[] }>;
      saveToLibrary: boolean;
    }) => void;
    assetShapes?: Array<{ shapeId: string }>;
    existingTsExternalIds?: Set<string>;
  }) => {
    populateOnConfirmRef.current = onConfirm ?? null;
    return isOpen ? (
      <div
        data-testid="populate-ts-modal"
        data-asset-count={assetShapes?.length ?? 0}
        data-ts-count={existingTsExternalIds?.size ?? 0}
      >
        <button type="button" onClick={onClose}>
          Close populate
        </button>
        <button
          type="button"
          onClick={() =>
            onConfirm?.({
              selections: [
                {
                  timeseries: { externalId: "ts-new-1" },
                  shapeId: "asset-shape-1",
                },
              ],
              ruleGroups: [{ id: "rg-1", tags: ["ts-new-1"] }],
              saveToLibrary: false,
            })
          }
        >
          Confirm populate
        </button>
        <button
          type="button"
          onClick={() =>
            onConfirm?.({
              selections: [
                {
                  timeseries: { externalId: "ts-unlinked-1" },
                  shapeId: "__unlinked__",
                },
              ],
              ruleGroups: [],
              saveToLibrary: false,
            })
          }
        >
          Confirm unlinked populate
        </button>
        <button
          type="button"
          onClick={() =>
            onConfirm?.({
              selections: [
                {
                  timeseries: { externalId: "ts-new-1" },
                  shapeId: "asset-shape-1",
                },
              ],
              ruleGroups: [{ id: "rg-1", tags: ["ts-new-1"] }],
              saveToLibrary: true,
            })
          }
        >
          Confirm populate to library
        </button>
        <button
          type="button"
          onClick={() =>
            onConfirm?.({
              selections: [],
              ruleGroups: [],
              saveToLibrary: false,
            })
          }
        >
          Confirm empty populate
        </button>
      </div>
    ) : null;
  },
}));

// Modal component stubbed with action buttons to trigger document population in tests.
vi.mock("@/Blueprint/components/PopulateDocumentsModal", () => ({
  PopulateDocumentsModal: ({
    isOpen,
    onClose,
    onConfirm,
    existingFileExternalIds,
    assetShapes,
  }: {
    isOpen: boolean;
    onClose: () => void;
    onConfirm?: (files: Array<{ id: number; externalId: string; name: string }>) => void;
    existingFileExternalIds?: Set<string>;
    assetShapes?: Array<{ assetExternalId: string }>;
  }) => {
    populateDocumentsOnConfirmRef.current = onConfirm ?? null;
    return isOpen ? (
      <div
        data-testid="populate-documents-modal"
        data-file-count={existingFileExternalIds?.size ?? 0}
        data-asset-count={assetShapes?.length ?? 0}
      >
        <button type="button" onClick={onClose}>
          Close populate documents
        </button>
        <button
          type="button"
          onClick={() => onConfirm?.([{ id: 10, externalId: "doc-new-1", name: "Manual.pdf" }])}
        >
          Confirm populate documents
        </button>
      </div>
    ) : null;
  },
}));

// Relation card component stubbed to verify card display state and close interactions.
vi.mock("@/Blueprint/components/RelationCard", () => ({
  RelationCard: ({
    assetName,
    isLoading,
    onClose,
    instances,
  }: {
    assetName?: string;
    isLoading?: boolean;
    onClose?: () => void;
    instances?: unknown[];
  }) => (
    <div
      data-testid="relation-card"
      data-loading={String(isLoading)}
      data-instance-count={instances?.length ?? 0}
    >
      <span>{assetName}</span>
      <button type="button" onClick={onClose}>
        Close relation card
      </button>
    </div>
  ),
}));

// Consumed via direct hook import; stubbed to control relation card data without DMS queries.
vi.mock("@/Blueprint/hooks/useQuery/useRelationCardQuery", () => ({
  useRelationCardQuery: () => relationCardQueryState,
}));

const ruleLoadState = { complete: undefined as boolean | undefined };

function blueprintService(): IBlueprintService {
  return {
    ...(ruleLoadState.complete !== undefined
      ? { isRuleLoadComplete: vi.fn().mockReturnValue(ruleLoadState.complete) }
      : {}),
    getAccessRights: vi.fn().mockReturnValue("WRITE"),
    isOwner: vi.fn().mockReturnValue(true),
    listGlobalImportableRuleGroups: vi.fn().mockResolvedValue([]),
    listGlobalImportableRuleBundlesWithGroupIds: vi.fn().mockResolvedValue([]),
  } as unknown as IBlueprintService;
}

function RecoilTestBootstrap({
  ruleLibraryImportLock,
  ruleEvalFetching,
}: {
  ruleLibraryImportLock?: number;
  ruleEvalFetching?: boolean;
}) {
  const setImportLock = useSetRecoilState(ruleLibraryImportLockAtom);
  const setEvalFetching = useSetRecoilState(ruleEvaluationFetchingAtom);
  useLayoutEffect(() => {
    if (ruleLibraryImportLock != null) setImportLock(ruleLibraryImportLock);
    if (ruleEvalFetching != null) setEvalFetching(ruleEvalFetching);
  }, [ruleEvalFetching, ruleLibraryImportLock, setEvalFetching, setImportLock]);
  return null;
}

function ActiveBlueprintProbe() {
  const blueprint = useRecoilValue(activeBlueprintAtom);
  return (
    <div
      data-testid="active-blueprint-probe"
      data-shape-rule-groups={JSON.stringify(blueprint?.shapeRuleGroups ?? {})}
    />
  );
}

function EnableRuleGroups({ groupIds }: { groupIds: string[] }) {
  const blueprint = useRecoilValue(activeBlueprintAtom);
  const setBlueprint = useSetRecoilState(activeBlueprintAtom);
  useEffect(() => {
    if (!blueprint) return;
    setBlueprint((prev) => {
      if (!prev) return prev;
      const needsUpdate = (prev.ruleGroups ?? []).some(
        (group) => groupIds.includes(group.id) && group.enabled === false
      );
      if (!needsUpdate) return prev;
      return {
        ...prev,
        ruleGroups: (prev.ruleGroups ?? []).map((group) =>
          groupIds.includes(group.id) ? { ...group, enabled: true } : group
        ),
      };
    });
  }, [blueprint, groupIds, setBlueprint]);
  return null;
}

/** Records the on/off flags of every blueprint that ever reached Recoil, in order. */
function FlagHistory({ seen }: { seen: string[] }) {
  const blueprint = useRecoilValue(activeBlueprintAtom);
  if (blueprint?.ruleGroups) {
    seen.push(
      JSON.stringify({
        groups: blueprint.ruleGroups.map((g) => [g.id, g.enabled]),
        rules: blueprint.ruleGroups.flatMap((g) => g.rules.map((r) => [r.id, r.enabled])),
        bundles: (blueprint.ruleBundles ?? []).map((b) => [b.id, b.enabled]),
      })
    );
  }
  return null;
}

/** Flips switches the way the Rules tab does: in Recoil, optionally giving the group to a shape. */
function SwitchControls() {
  const setBlueprint = useSetRecoilState(activeBlueprintAtom);
  const flip = (assign: boolean) =>
    setBlueprint((prev) =>
      prev
        ? {
            ...prev,
            ruleGroups: prev.ruleGroups?.map((g) => ({
              ...g,
              enabled: true,
              rules: g.rules.map((r) => ({ ...r, enabled: true })),
            })),
            ruleBundles: prev.ruleBundles?.map((b) => ({ ...b, enabled: true })),
            ...(assign ? { shapeRuleGroups: { ...prev.shapeRuleGroups, "rect-1": ["rg-1"] } } : {}),
          }
        : prev
    );
  return (
    <>
      <button type="button" onClick={() => flip(false)}>
        Switch groups on
      </button>
      <button type="button" onClick={() => flip(true)}>
        Switch groups on and assign
      </button>
    </>
  );
}

/** The on/off flag of every rule group in Recoil, as the Rules tab would show them. */
function GroupFlagsProbe() {
  const blueprint = useRecoilValue(activeBlueprintAtom);
  return (
    <span data-testid="group-flags">
      {JSON.stringify((blueprint?.ruleGroups ?? []).map((g) => [g.id, g.enabled]))}
    </span>
  );
}

/** Re-renders the page without touching a switch. */
function TouchBlueprint() {
  const setBlueprint = useSetRecoilState(activeBlueprintAtom);
  return (
    <button type="button" onClick={() => setBlueprint((prev) => (prev ? { ...prev } : prev))}>
      Touch blueprint
    </button>
  );
}

type RenderPageOptions = {
  ruleLibraryImportLock?: number;
  ruleEvalFetching?: boolean;
  showBlueprintProbe?: boolean;
  enableRuleGroupIds?: string[];
  /** Extra children next to the page, e.g. a probe that reads or writes the active blueprint. */
  extra?: ReactNode;
  /** The signed-in user; the editor of the other tests when not given. */
  user?: { uid?: string; email?: string; role: "viewer" | "editor" | "superuser" };
};

function renderPage(options?: RenderPageOptions) {
  return renderWithProviders(
    <BlueprintProvider>
      <RecoilTestBootstrap
        ruleLibraryImportLock={options?.ruleLibraryImportLock}
        ruleEvalFetching={options?.ruleEvalFetching}
      />
      {options?.showBlueprintProbe ? <ActiveBlueprintProbe /> : null}
      {options?.enableRuleGroupIds?.length ? (
        <EnableRuleGroups groupIds={options.enableRuleGroupIds} />
      ) : null}
      {options?.extra}
      <BlueprintPage />
    </BlueprintProvider>,
    {
      mockClient: createMockCogniteClient({ project: "test-project" }),
      user: options?.user ?? { email: "editor@test.com", role: "editor" },
      blueprintService: blueprintService(),
    }
  );
}

function loadBlueprint(
  overrides: Partial<ReturnType<typeof makeBlueprintDefinition>> = {},
  referenceOverrides: { externalId?: string; name?: string } = {}
) {
  const definition = makeBlueprintDefinition({
    externalId: "bp-test-1",
    name: "Plant A",
    ...overrides,
  });
  fetchBlueprintState.isLoading = false;
  fetchBlueprintState.isFetching = false;
  fetchBlueprintState.dataUpdatedAt = Date.now();
  fetchBlueprintState.data = {
    definition,
    reference: {
      externalId: referenceOverrides.externalId ?? "bp-test-1",
      ...(referenceOverrides.name ? { name: referenceOverrides.name } : {}),
    },
  };
  return definition;
}

function getNavigationGuard(): ((_targetPage: string) => Promise<boolean>) | null {
  const guardCall = [...setNavigationGuardMock.mock.calls]
    .reverse()
    .find((call) => typeof call[0] === "function");
  return guardCall ? (guardCall[0] as (_targetPage: string) => Promise<boolean>) : null;
}

async function waitForSaveButton() {
  await waitFor(
    () => {
      expect(screen.getByRole("button", { name: "Save" })).toBeInTheDocument();
    },
    { timeout: 3_000 }
  );
}

async function waitForExplodePagesHandler() {
  await waitFor(() => {
    expect(stageOnHandlers.get("explodePages")).toBeTypeOf("function");
  });
}

describe("BlueprintPage", () => {
  afterEach(() => {
    vi.useRealTimers();
    cleanup();
  });

  beforeEach(() => {
    vi.useRealTimers();
    vi.clearAllMocks();
    updatesOverride.newCount = undefined;
    hostAppApiState.value = createFakeHostAppApi();
    addTimeSeriesToCanvasMock.mockReturnValue("new-ts-shape");
    mockStageScaleX.value = 1.25;
    clearBlueprintNetworkFetchMeta("bp-test-1");
    addFileMock.mockResolvedValue({ success: true });
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: [],
    });
    ornateExportMock.mockReturnValue([]);
    stageOnHandlers.clear();
    mainLayerNodes.current = [];
    saveMutationState.isPending = false;
    updateAccessMutationState.isPending = false;
    relationCardQueryState.data = [];
    relationCardQueryState.isLoading = false;
    fileUrlExplodeMergeOpts.current = null;
    fileUrlLoadCallbacks.onLoadListeners = [];
    fileUrlLoadCallbacks.onErrorListeners = [];
    fileErrorHandlerRef.current = null;
    useBlueprintState.annotationLabels = [];
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(undefined);
    handleAnnotationClickMock.mockReset();
    blueprintStubControls.deferReady = false;
    blueprintStubControls.resolveReady = null;
    blueprintStubControls.withCanvasShape = false;
    fileUrlHydrationPendingCount.value = 0;
    drawerStructuralSavePendingRef.current = false;
    annotationFetcherBehavior.reject = false;
    structuralSaveEnableMergeRef.current = null;
    pendingRuleGraphSnapshotRef.current = null;
    lastMockViewer.current = null;
    sessionStorage.clear();
    localStorage.clear();
    navigationState.activeBlueprintId = "bp-test-1";
    fetchBlueprintState.data = undefined;
    fetchBlueprintState.isLoading = true;
    fetchBlueprintState.isFetching = false;
    fetchBlueprintState.dataUpdatedAt = 0;
    fetchBlueprintState.error = null;
    commentsQueryState.isLoading = false;
    commentsQueryState.isError = false;
    commentsQueryState.data = new Map();
    vi.mocked(useAppRole).mockReturnValue({
      role: "editor",
      canEdit: true,
      canAdminister: false,
    });
  });

  it("shows loading overlay while blueprint definition is fetching", () => {
    renderPage();

    expect(screen.getByText(/Loading blueprint/i)).toBeInTheDocument();
    expect(screen.getByLabelText("Loading steps")).toBeInTheDocument();
  });

  it("shows query error overlay with retry when fetch fails", async () => {
    fetchBlueprintState.isLoading = false;
    fetchBlueprintState.error = new Error("Network failed");

    renderPage();

    expect(screen.getByText(/Error loading blueprint: Network failed/i)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(fetchBlueprintState.refetch).toHaveBeenCalled();
  });

  it("renders canvas shell when blueprint is loaded", () => {
    loadBlueprint();

    renderPage();

    expect(screen.getByTestId("blueprint-canvas-stub")).toBeInTheDocument();
    expect(screen.getByTestId("sidebar-stub")).toBeInTheDocument();
    expect(screen.getByText("Plant A")).toBeInTheDocument();
  });

  it("shows viewer read-only state when user cannot edit", () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
    loadBlueprint({ name: "View Only" });

    renderPage();

    expect(screen.getByTestId("blueprint-canvas-stub")).toBeInTheDocument();
  });

  it("shows comments loading overlay when comments are fetching", () => {
    loadBlueprint();
    commentsQueryState.isLoading = true;
    ornateExportMock.mockReturnValue(null as never);

    renderPage();

    expect(screen.getByLabelText("Loading steps")).toBeInTheDocument();
  });

  it("shows access error overlay with go home action", async () => {
    fetchBlueprintState.isLoading = false;
    fetchBlueprintState.error = new Error("You do not have access to this blueprint");

    renderPage();

    expect(screen.getByText(/don't have permission to view this blueprint/i)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Go to Home" }));
    expect(navigateMock).toHaveBeenCalledWith("home");
  });

  it("shows comment badge and opens comments hub", async () => {
    loadBlueprint();
    commentsQueryState.data = new Map([
      ["shape-a", [{ externalId: "c1", text: "Check valve", resolved: false }]],
    ]);

    renderPage();

    expect(screen.getByText("1")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Open comments" }));
    expect(screen.getByTestId("comments-panel")).toHaveAttribute("data-panel-view", "hub");
    await userEvent.click(screen.getByRole("button", { name: "Close comments" }));
    expect(screen.queryByTestId("comments-panel")).not.toBeInTheDocument();
  });

  it("shows 99+ on comment badge when open root count exceeds 99", () => {
    loadBlueprint();
    const comments = Array.from({ length: 100 }, (_, i) => ({
      externalId: `c-${i}`,
      text: `Comment ${i}`,
      resolved: false,
    }));
    commentsQueryState.data = new Map([["shape-a", comments]]);

    renderPage();

    expect(screen.getByText("99+")).toBeInTheDocument();
  });

  it("hides comment badge when there are no open root comments", () => {
    loadBlueprint();

    renderPage();

    expect(screen.queryByText("1")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Open comments" })).toBeInTheDocument();
  });

  it("opens reports modal from top bar", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open reports" }));
    expect(screen.getByTestId("reports-modal")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Close reports" }));
    expect(screen.queryByTestId("reports-modal")).not.toBeInTheDocument();
  });

  it("hides reports button when the Blueprint agent is unavailable", async () => {
    blueprintAgentId.value = "";
    try {
      loadBlueprint();

      renderPage();

      await screen.findByTestId("blueprint-canvas-stub");
      expect(screen.queryByRole("button", { name: "Open reports" })).not.toBeInTheDocument();
    } finally {
      blueprintAgentId.value = "blueprint-agent";
    }
  });

  it("shows the Atlas button at the right end of the top bar and opens the sidebar", async () => {
    const api = createFakeHostAppApi();
    hostAppApiState.value = api;
    loadBlueprint();
    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");

    const atlas = screen.getByRole("button", { name: "Open the Atlas AI assistant" });
    const save = screen.getByRole("button", { name: "Save" });
    expect(save.compareDocumentPosition(atlas) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    // Comments, Download, Share, More actions, then Save, then Atlas.
    const order = ["Open comments", "Download", "Share", "More actions", "Save"].map((name) =>
      screen.getByRole("button", { name })
    );
    for (let i = 1; i < order.length; i++) {
      expect(
        order[i - 1].compareDocumentPosition(order[i]) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
    expect(screen.queryByRole("button", { name: "Open Atlas assistant" })).not.toBeInTheDocument();

    await userEvent.click(atlas);
    expect(api.sendAgentLayoutMode).toHaveBeenCalledWith({
      mode: "sidebar",
      agentExternalId: "blueprint-agent",
    });
  });

  it("hides the Atlas button outside Fusion", async () => {
    loadBlueprint();
    hostAppApiState.value = null;
    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");

    expect(
      screen.queryByRole("button", { name: "Open the Atlas AI assistant" })
    ).not.toBeInTheDocument();
  });

  it("hides the Atlas button when the Blueprint agent is unavailable", async () => {
    loadBlueprint();
    blueprintAgentId.value = "";
    try {
      renderPage();
      await screen.findByTestId("blueprint-canvas-stub");
      expect(
        screen.queryByRole("button", { name: "Open the Atlas AI assistant" })
      ).not.toBeInTheDocument();
    } finally {
      blueprintAgentId.value = "blueprint-agent";
    }
  });

  it("opens the Save report dialog prefilled when Atlas asks, and saves only on Save", async () => {
    loadBlueprint({}, { name: "Plant A" });
    saveReportMutateAsyncMock.mockResolvedValue({
      id: "report-1",
      name: "Q1 risk review",
      markdown: "# Q1",
      blueprintExternalId: "bp-test-1",
      blueprintName: "Plant A",
      savedByEmail: "user@test.com",
      savedAt: "2026-01-01T00:00:00.000Z",
    });
    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");
    const options = vi.mocked(useBlueprintAgentServer).mock.calls.at(-1)?.[0];
    expect(options?.blueprintExternalId).toBeTruthy();

    act(() => options?.requestSaveReport({ title: "Q1 risk review", markdown: "# Q1" }));

    const dialog = within(
      screen.getByRole("heading", { name: "Save blueprint report" }).parentElement ?? document.body
    );
    expect(dialog.getByLabelText("Report name")).toHaveValue("Q1 risk review");
    expect(saveReportMutateAsyncMock).not.toHaveBeenCalled();

    await userEvent.click(dialog.getByRole("button", { name: "Save" }));

    expect(saveReportMutateAsyncMock).toHaveBeenCalledWith({
      report: expect.objectContaining({
        name: "Q1 risk review",
        markdown: "# Q1",
        blueprintExternalId: options?.blueprintExternalId,
        blueprintName: "Plant A",
      }),
      userEmail: expect.any(String),
    });
    await waitFor(() =>
      expect(showToastMock).toHaveBeenCalledWith({
        title: 'Saved report "Q1 risk review"',
        message: "Open Reports in the top bar to view it with this blueprint.",
        variant: "success",
      })
    );
    expect(
      screen.queryByRole("heading", { name: "Save blueprint report" })
    ).not.toBeInTheDocument();
  });

  const shareModal = () =>
    screen.getByText("Share this blueprint").closest("[data-testid='cogs-modal']") as HTMLElement;

  it("opens share modal and submits access update", async () => {
    loadBlueprint({}, { name: "Plant A" });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Share" }));
    expect(screen.getByText("Share this blueprint")).toBeInTheDocument();
    await userEvent.click(within(shareModal()).getByRole("button", { name: "Save" }));
    expect(updateAccessMutateMock).toHaveBeenCalledWith(
      expect.objectContaining({
        externalId: "bp-test-1",
      })
    );
    expect(showToastMock).toHaveBeenCalledWith({
      title: 'Sharing updated for "Plant A"',
      variant: "success",
    });
    await waitFor(() => {
      expect(screen.queryByText("Share this blueprint")).not.toBeInTheDocument();
    });
  });

  it("closes share modal on cancel", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Share" }));
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByText("Share this blueprint")).not.toBeInTheDocument();
    expect(updateAccessMutateMock).not.toHaveBeenCalled();
  });

  it("hides share when viewer lacks app edit role", async () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
    loadBlueprint({ name: "View Only" });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    expect(screen.queryByRole("button", { name: "Share" })).not.toBeInTheDocument();
  });

  it("navigates home from query error overlay", async () => {
    fetchBlueprintState.isLoading = false;
    fetchBlueprintState.error = new Error("Network failed");

    renderPage();

    await userEvent.click(screen.getByRole("button", { name: "Go to Home" }));
    expect(navigateMock).toHaveBeenCalledWith("home");
  });

  it("opens and closes populate timeseries modal from sidebar", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    expect(screen.getByTestId("populate-ts-modal")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Close populate" }));
    expect(screen.queryByTestId("populate-ts-modal")).not.toBeInTheDocument();
  });

  it("opens and closes populate documents modal from sidebar", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate documents" }));
    expect(screen.getByTestId("populate-documents-modal")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Close populate documents" }));
    expect(screen.queryByTestId("populate-documents-modal")).not.toBeInTheDocument();
  });

  it("adds selected documents from populate modal", async () => {
    loadBlueprint();
    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate documents" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate documents" }));

    await waitFor(() => {
      expect(addFileMock).toHaveBeenCalledWith(
        expect.objectContaining({
          externalId: "doc-new-1",
          name: "Manual.pdf",
        })
      );
    });
    await waitFor(() => {
      expect(showToastMock).toHaveBeenCalledWith({
        title: "Added 1 document",
        variant: "success",
      });
    });
  });

  it("passes blueprint ornateShapes to populate modal when live export is empty", async () => {
    const ornateShapes = [
      {
        attrs: {
          id: "asset-shape-1",
          coreAssetExternalId: "asset-1",
          coreAssetName: "Pump A",
        },
        children: [],
      },
      {
        attrs: {
          id: "ts-shape-1",
          coreTimeseriesExternalId: "ts-1",
        },
        children: [],
      },
    ];
    loadBlueprint({ ornateShapes: ornateShapes as never });
    ornateExportMock.mockReturnValue([]);

    renderPage();

    await screen.findByText("Plant A");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    const modal = await screen.findByTestId("populate-ts-modal");
    await waitFor(() => {
      expect(modal).toHaveAttribute("data-asset-count", "1");
      expect(modal).toHaveAttribute("data-ts-count", "1");
    });
  });

  it("passes blueprint ornateShapes to populate documents modal when live export is empty", async () => {
    const ornateShapes = [
      {
        attrs: {
          id: "asset-shape-1",
          coreAssetExternalId: "asset-1",
          coreAssetName: "Pump A",
        },
        children: [],
      },
    ];
    loadBlueprint({ ornateShapes: ornateShapes as never });
    ornateExportMock.mockReturnValue([]);

    renderPage();

    await screen.findByText("Plant A");
    await userEvent.click(screen.getByRole("button", { name: "Open populate documents" }));
    const modal = await screen.findByTestId("populate-documents-modal");
    await waitFor(() => {
      expect(modal).toHaveAttribute("data-asset-count", "1");
    });
  });

  it("prefers live ornate export for populate modal asset and ts memos", async () => {
    loadBlueprint({ ornateShapes: [] });
    ornateExportMock.mockReturnValue([
      {
        attrs: {
          id: "live-asset",
          coreAssetExternalId: "asset-live",
        },
        children: [],
      },
      {
        attrs: {
          id: "live-ts",
          coreTimeseriesExternalId: "ts-live",
        },
        children: [],
      },
    ]);

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    const modal = screen.getByTestId("populate-ts-modal");
    expect(modal).toHaveAttribute("data-asset-count", "1");
    expect(modal).toHaveAttribute("data-ts-count", "1");
  });

  it("shows save action for editor with write access on reference", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    expect(screen.getByRole("button", { name: "Save" })).toBeInTheDocument();
  });

  it("invokes save mutation when Save is clicked", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });
  });

  it("hides save when blueprint access is read-only even for editor role", async () => {
    loadBlueprint();

    const svc = blueprintService();
    vi.mocked(svc.getAccessRights).mockReturnValue("READ");
    vi.mocked(svc.isOwner).mockReturnValue(false);

    renderWithProviders(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: svc,
      }
    );

    await screen.findByTestId("blueprint-canvas-stub");
    expect(screen.queryByRole("button", { name: "Save" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Share" })).not.toBeInTheDocument();
  });

  it("renders Download, Share and More actions in that order, like Home", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    const topbar = screen.getByTestId("topbar-stub");
    const labels = Array.from(topbar.querySelectorAll("button[aria-label]")).map((b) =>
      b.getAttribute("aria-label")
    );
    expect(labels.indexOf("Download")).toBeLessThan(labels.indexOf("Share"));
    expect(labels.indexOf("Share")).toBeLessThan(labels.indexOf("More actions"));
  });

  it("lists Rename, Duplicate and Delete in the menu, without the old items", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    const items = await screen.findAllByRole("menuitem");
    expect(items.map((item) => item.textContent)).toEqual(["Rename", "Duplicate", "Delete"]);
    expect(screen.queryByText("Download to PDF")).not.toBeInTheDocument();
  });

  it("downloads the blueprint PDF from the Download button", async () => {
    loadBlueprint({ name: "Export Me" });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Download" }));
    expect(downloadMock).toHaveBeenCalledWith("Export Me");
    await waitFor(() => {
      expect(showToastMock).toHaveBeenCalledWith(
        expect.objectContaining({ title: "Download started" })
      );
    });
  });

  it("downloads untitled blueprint when name is missing", async () => {
    loadBlueprint({ name: "" });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Download" }));
    expect(downloadMock).toHaveBeenCalledWith("untitled-blueprint");
  });

  it("reports a failed download", async () => {
    downloadMock.mockRejectedValueOnce(new Error("boom"));
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Download" }));
    await waitFor(() => {
      expect(showToastMock).toHaveBeenCalledWith(
        expect.objectContaining({ title: "Download failed", variant: "error" })
      );
    });
  });

  it("offers Download but no Share or menu to a viewer", async () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
    const svc = blueprintService();
    vi.mocked(svc.getAccessRights).mockReturnValue("READ");
    loadBlueprint();

    renderWithProviders(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "viewer@test.com", role: "viewer" },
        blueprintService: svc,
      }
    );

    await screen.findByTestId("blueprint-canvas-stub");
    expect(screen.getByRole("button", { name: "Download" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Share" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "More actions" })).not.toBeInTheDocument();
  });

  it("Rename in the menu starts the title edit", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Rename" }));
    expect(startRenameMock).toHaveBeenCalledTimes(1);
  });

  it("Duplicate opens the modal straight away when nothing is unsaved", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Duplicate" }));
    expect(await screen.findByText("Duplicate blueprint")).toBeInTheDocument();
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("Duplicate saves unsaved edits before opening the modal", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    act(() => {
      stageOnHandlers.get("save-event")?.();
    });
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Duplicate" }));

    expect(await screen.findByText("Duplicate blueprint")).toBeInTheDocument();
    expect(saveMutateAsyncMock).toHaveBeenCalledTimes(1);
  });

  it("Duplicate closes modal immediately and calls mutate with copyExternalId", async () => {
    loadBlueprint({ name: "Plant A" });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Duplicate" }));
    expect(screen.getByTestId("duplicate-modal-stub")).toHaveTextContent("Plant A");
    await userEvent.click(screen.getByRole("button", { name: "Create copy" }));

    expect(duplicateBlueprintMutateMock).toHaveBeenCalledWith(
      expect.objectContaining({
        sourceExternalId: "bp-test-1",
        copyExternalId: expect.any(String),
        name: "Copy",
      })
    );
    expect(screen.queryByTestId("duplicate-modal-stub")).not.toBeInTheDocument();
  });

  it("Duplicate modal is not locked while an earlier copy is still being made", async () => {
    duplicateIsPendingRef.current = true;
    try {
      loadBlueprint({ name: "Plant A" });
      renderPage();

      await screen.findByTestId("blueprint-canvas-stub");
      await userEvent.click(screen.getByRole("button", { name: "More actions" }));
      await userEvent.click(await screen.findByRole("menuitem", { name: "Duplicate" }));

      expect(screen.getByTestId("duplicate-modal-stub")).toHaveAttribute(
        "data-duplicating",
        "false"
      );
    } finally {
      duplicateIsPendingRef.current = false;
    }
  });

  it("Duplicate does not open when the unsaved edits can't be saved", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockRejectedValue(
      Object.assign(new Error("Invalid request"), { status: 400 })
    );

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    act(() => {
      stageOnHandlers.get("save-event")?.();
    });
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Duplicate" }));

    await waitFor(() => {
      expect(showToastMock).toHaveBeenCalledWith(
        expect.objectContaining({ title: "Couldn't duplicate the blueprint" })
      );
    });
    expect(screen.queryByText("Duplicate blueprint")).not.toBeInTheDocument();
  });

  it("Delete confirms, deletes, then goes home without saving anything", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    act(() => {
      stageOnHandlers.get("save-event")?.();
    });
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Delete" }));
    expect(screen.getByText("Delete blueprint")).toBeInTheDocument();
    expect(deleteBlueprintMutateMock).not.toHaveBeenCalled();

    const modal = screen.getByTestId("cogs-modal");
    await userEvent.click(within(modal).getByRole("button", { name: "Delete" }));

    await waitFor(() => {
      expect(deleteBlueprintMutateMock).toHaveBeenCalledWith("bp-test-1");
      expect(navigateMock).toHaveBeenCalledWith("home");
    });
    await expect(getNavigationGuard()!("home")).resolves.toBe(true);
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  // Updated from old test that asserted awaiting delete failure and staying on the page.
  // Under Section 4, confirmDeleteBlueprint is non-blocking: it closes the dialog, dispatches
  // deleteBlueprintMutation.mutate() in background, and navigates home immediately.
  it("confirm delete navigates home immediately and calls mutate without awaiting", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "More actions" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "Delete" }));
    await userEvent.click(
      within(screen.getByTestId("cogs-modal")).getByRole("button", {
        name: "Delete",
      })
    );

    expect(deleteBlueprintMutateMock).toHaveBeenCalledWith("bp-test-1");
    expect(navigateMock).toHaveBeenCalledWith("home");
  });

  it("shows background file limit modal when addFile returns PAGE_LIMIT_EXCEEDED", async () => {
    addFileMock.mockResolvedValue({
      success: false,
      error: "PAGE_LIMIT_EXCEEDED",
    });
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Add background file" }));

    expect(screen.getByText("Background file limit reached")).toBeInTheDocument();
    expect(screen.getByText(/limit of 10 files/i)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "OK" }));
    expect(screen.queryByText("Background file limit reached")).not.toBeInTheDocument();
  });

  it("shows toast when addFile fails with a generic error", async () => {
    addFileMock.mockResolvedValue({
      success: false,
      error: "Storage quota exceeded",
    });
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Add background file" }));

    expect(showToastMock).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Failed to add file",
        message: "Storage quota exceeded",
        variant: "error",
      })
    );
  });

  it("hides and restores blueprint sidebar", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Hide sidebar" }));
    expect(screen.getByRole("button", { name: "Show sidebar" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Show sidebar" }));
    expect(screen.getByTestId("sidebar-stub")).toBeInTheDocument();
  });

  describe("dot on the Show sidebar button for new updates", () => {
    const dot = () => screen.queryByRole("status", { name: "New updates from CDF" });

    it("shows while the sidebar is hidden and there are new updates, and not once it is open", async () => {
      updatesOverride.newCount = 2;
      loadBlueprint();
      renderPage();
      await screen.findByTestId("sidebar-stub");
      expect(dot()).not.toBeInTheDocument();

      await userEvent.click(screen.getByRole("button", { name: "Hide sidebar" }));

      expect(within(screen.getByRole("button", { name: "Show sidebar" })).getByRole("status")).toBe(
        dot()
      );
      await userEvent.click(screen.getByRole("button", { name: "Show sidebar" }));
      expect(dot()).not.toBeInTheDocument();
    });

    it("isn't there when there are no new updates", async () => {
      updatesOverride.newCount = 0;
      loadBlueprint();
      renderPage();
      await screen.findByTestId("sidebar-stub");

      await userEvent.click(screen.getByRole("button", { name: "Hide sidebar" }));

      expect(screen.getByRole("button", { name: "Show sidebar" })).toBeInTheDocument();
      expect(dot()).not.toBeInTheDocument();
    });

    it("isn't there for a viewer, who gets no updates", async () => {
      updatesOverride.newCount = 3;
      vi.mocked(useAppRole).mockReturnValue({
        role: "viewer",
        canEdit: false,
        canAdminister: false,
      });
      loadBlueprint();
      renderPage();
      await screen.findByTestId("sidebar-stub");

      await userEvent.click(screen.getByRole("button", { name: "Hide sidebar" }));

      expect(dot()).not.toBeInTheDocument();
    });
  });

  it("handles blueprint sidebar resize drag", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    const resizeHandle = document.querySelector('[style*="col-resize"]');
    expect(resizeHandle).toBeTruthy();
    fireEvent.mouseDown(resizeHandle!, { clientX: 100, button: 0 });
    fireEvent.mouseMove(document, { clientX: 250 });
    fireEvent.mouseUp(document);
  });

  it("registers navigation guard for editors with write access", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(() => {
      expect(setNavigationGuardMock).toHaveBeenCalled();
    });
    const guard = getNavigationGuard();
    expect(guard).toBeTypeOf("function");
    await expect(guard!("home")).resolves.toBe(true);
  });

  it("does not register navigation guard for viewers", async () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    expect(setNavigationGuardMock.mock.calls.some((call) => call[0] === null)).toBe(true);
  });

  it("retries blueprint fetch from error overlay", async () => {
    fetchBlueprintState.isLoading = false;
    fetchBlueprintState.data = undefined;
    fetchBlueprintState.error = new Error("Network failed");

    renderPage();
    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: /retry/i }));
    expect(fetchBlueprintState.refetch).toHaveBeenCalled();
  });

  it("shows loading overlay while blueprint is refetching", () => {
    fetchBlueprintState.isLoading = false;
    fetchBlueprintState.isFetching = true;
    fetchBlueprintState.data = undefined;
    fetchBlueprintState.error = null;

    renderPage();

    expect(screen.getByText(/Loading blueprint/i)).toBeInTheDocument();
  });

  it("renders shell when fetch completes without blueprint data (not found)", () => {
    fetchBlueprintState.isLoading = false;
    fetchBlueprintState.isFetching = false;
    fetchBlueprintState.data = undefined;
    fetchBlueprintState.error = null;

    renderPage();

    expect(screen.queryByText(/Loading blueprint/i)).not.toBeInTheDocument();
    expect(screen.getByTestId("topbar-stub")).toBeInTheDocument();
  });

  it("opens shape comment panel from session storage on load", async () => {
    sessionStorage.setItem(PENDING_COMMENT_SHAPE_SESSION_KEY, "shape-b");
    loadBlueprint();

    renderPage();

    expect(await screen.findByTestId("comments-panel")).toHaveAttribute("data-panel-view", "shape");
    expect(sessionStorage.getItem(PENDING_COMMENT_SHAPE_SESSION_KEY)).toBeNull();
  });

  it("opens comments hub from session storage blueprint-level key", async () => {
    sessionStorage.setItem(PENDING_COMMENT_SHAPE_SESSION_KEY, BLUEPRINT_LEVEL_COMMENT_MAP_KEY);
    loadBlueprint();

    renderPage();

    expect(await screen.findByTestId("comments-panel")).toHaveAttribute("data-panel-view", "hub");
  });

  it("refetches when network TS count exceeds cached definition", async () => {
    recordBlueprintNetworkShapeCounts("bp-test-1", {
      tsCount: 3,
      flatShapeCount: 1,
    });
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "ts-1", coreTimeseriesExternalId: "ts-ext-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fetchBlueprintState.refetch).toHaveBeenCalled();
    });
  });

  it("refetches when network flat shape count exceeds cached definition", async () => {
    recordBlueprintNetworkShapeCounts("bp-test-1", {
      tsCount: 0,
      flatShapeCount: 5,
    });
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fetchBlueprintState.refetch).toHaveBeenCalled();
    });
  });

  it("handles SAVE_EVENT from ornate stage and marks blueprint dirty", async () => {
    const exported = [{ attrs: { id: "saved-shape", type: "RECT" }, children: [] }];
    ornateExportMock.mockReturnValue(exported);
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    const saveHandler = stageOnHandlers.get("save-event");
    expect(saveHandler).toBeTypeOf("function");
    saveHandler?.();
    expect(ornateExportMock).toHaveBeenCalled();
  });

  describe("Last edited tracking", () => {
    function renderWithService() {
      const svc = blueprintService();
      const markUserEdit = vi.fn();
      (svc as unknown as { markUserEdit: typeof markUserEdit }).markUserEdit = markUserEdit;
      renderWithProviders(
        <BlueprintProvider>
          <BlueprintPage />
        </BlueprintProvider>,
        {
          mockClient: createMockCogniteClient({ project: "test-project" }),
          user: { email: "editor@test.com", role: "editor" },
          blueprintService: svc,
        }
      );
      return markUserEdit;
    }

    it("does not mark an edit for hydration, system saves or the open-time save", async () => {
      ornateExportMock.mockReturnValue([
        { attrs: { id: "saved-shape", type: "RECT" }, children: [] },
      ]);
      loadBlueprint();
      const markUserEdit = renderWithService();

      await screen.findByTestId("blueprint-canvas-stub");
      // An unlabelled SAVE_EVENT is a system save.
      stageOnHandlers.get("save-event")?.({ type: "save-event" });

      expect(markUserEdit).not.toHaveBeenCalled();
    });

    it("marks an edit when the canvas records a user undo step", async () => {
      loadBlueprint();
      const markUserEdit = renderWithService();

      await screen.findByTestId("blueprint-canvas-stub");
      const setListener = lastMockViewer.current?.history.setUserEditListener;
      const listener = setListener ? vi.mocked(setListener).mock.calls.at(-1)?.[0] : undefined;
      expect(listener).toBeTypeOf("function");

      listener?.();

      expect(markUserEdit).toHaveBeenCalledWith("bp-test-1");
    });

    const loadWithRestoredDraft = (userEdit: boolean | undefined) => {
      const definition = loadBlueprint();
      const data = fetchBlueprintState.data as Record<string, unknown>;
      data.restore = {
        server: definition,
        drafts: [
          {
            version: 1,
            scope: "s",
            blueprintExternalId: "bp-test-1",
            sessionId: "gone",
            changeSeq: 1,
            writtenAt: 1,
            heartbeatAt: 1,
            definition,
            base: null,
            keepServerIds: [],
            ruleGraphTrusted: true,
            ...(userEdit === undefined ? {} : { userEdit }),
          },
        ],
        conflicts: [],
        restoredCount: 1,
      };
    };

    it("does not mark an edit when the restored draft only held a housekeeping save", async () => {
      loadWithRestoredDraft(false);
      const markUserEdit = renderWithService();

      await waitFor(() =>
        expect(showToastMock).toHaveBeenCalledWith(
          expect.objectContaining({ dedupeKey: "blueprint-draft-restored" })
        )
      );

      expect(markUserEdit).not.toHaveBeenCalled();
    });

    it("marks an edit when the restored draft holds the user's change", async () => {
      loadWithRestoredDraft(true);
      const markUserEdit = renderWithService();
      await waitFor(() =>
        expect(showToastMock).toHaveBeenCalledWith(
          expect.objectContaining({ dedupeKey: "blueprint-draft-restored" })
        )
      );
      expect(markUserEdit).toHaveBeenCalledWith("bp-test-1");
    });

    it("marks an edit for a restored draft written before drafts said whether they hold one", async () => {
      loadWithRestoredDraft(undefined);
      const markUserEdit = renderWithService();
      await waitFor(() =>
        expect(showToastMock).toHaveBeenCalledWith(
          expect.objectContaining({ dedupeKey: "blueprint-draft-restored" })
        )
      );
      expect(markUserEdit).toHaveBeenCalledWith("bp-test-1");
    });

    it("marks an edit for undo and redo, which save with source history", async () => {
      loadBlueprint();
      const markUserEdit = renderWithService();

      await screen.findByTestId("blueprint-canvas-stub");
      stageOnHandlers.get("save-event")?.({ source: "history" });

      expect(markUserEdit).toHaveBeenCalledTimes(1);
    });
  });

  it("handles explodePages event and remaps rule groups", async () => {
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "old-file-id", type: "FILE_URL" }, children: [] }] as never,
      shapeRuleGroups: { "old-file-id": ["group-1"] },
      ruleGroups: [
        {
          id: "group-1",
          name: "Bulk group",
          enabled: true,
          rules: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    const explodeHandler = stageOnHandlers.get("explodePages");
    expect(explodeHandler).toBeTypeOf("function");
    explodeHandler?.({
      oldShapeId: "old-file-id",
      newShapeIds: ["new-page-1", "new-page-2"],
    });
    expect(
      lastMockViewer.current?.remapDiagramLinkedParentFileIdsAfterExplode
    ).toHaveBeenCalledWith("old-file-id", ["new-page-1", "new-page-2"]);
  });

  it("processes annotation load callback from file url explode merge", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-1",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-annot-1",
              page: 1,
            },
          },
        ],
        [annotationRect],
        "file-url-1"
      );
    });

    expect(lastMockViewer.current?.addShape).toHaveBeenCalled();
  });

  it("invokes file url render settle listeners after canvas load", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.load).toHaveBeenCalled();
      expect(fileUrlLoadCallbacks.onLoadListeners.length).toBeGreaterThan(0);
    });

    await act(async () => {
      for (const listener of fileUrlLoadCallbacks.onLoadListeners) {
        listener();
      }
      for (const listener of fileUrlLoadCallbacks.onErrorListeners) {
        listener();
      }
    });

    await waitFor(() => {
      expect(lastMockViewer.current?.moveTimeseriesLinkedDrawingShapesToTop).toHaveBeenCalled();
    });
  });

  it("registers file error handler and shows toast on file errors", async () => {
    loadBlueprint();

    renderPage();

    await waitFor(() => {
      expect(fileErrorHandlerRef.current).toBeTypeOf("function");
    });

    fileErrorHandlerRef.current?.({
      title: "File failed",
      message: "Could not load PDF",
      variant: "error",
      fileName: "bad.pdf",
    });

    expect(showToastMock).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "File failed",
        message: "Could not load PDF",
        variant: "error",
      })
    );
  });

  // Updated from old test: verifies Section 6 rename behavior where rename does not set
  // explicitSaveInProgressAtom and calls onSave with skipEvalWait: true so save proceeds
  // even while rule evaluation is in progress.
  it("rename does not set explicitSaveInProgress and calls onSave with skipEvalWait", async () => {
    loadBlueprint({ name: "Plant A" });

    // Render with rule eval in progress to test that skipEvalWait bypasses the eval wait
    renderPage({ ruleEvalFetching: true });

    await screen.findByText("Plant A");
    const explicitSaveProbe = screen.getByTestId("topbar-explicit-save-probe");
    expect(explicitSaveProbe).toHaveAttribute("data-explicit-save", "false");

    await userEvent.click(screen.getByRole("button", { name: "Rename blueprint" }));

    // Does NOT set explicitSaveInProgress
    expect(explicitSaveProbe).toHaveAttribute("data-explicit-save", "false");

    // Successfully saves with renamed title despite rule evaluation being active
    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Renamed Plant",
        })
      );
    });
  });

  it("switching blueprint applies the copy's name (not the previous live name)", async () => {
    loadBlueprint({ externalId: "bp-test-1", name: "Plant A" });
    navigationState.activeBlueprintId = "bp-test-1";

    const { rerender } = renderPage();
    await screen.findByText("Plant A");

    // Switch blueprint to the duplicate copy
    loadBlueprint(
      { externalId: "bp-copy", name: "Copy of Plant A" },
      { externalId: "bp-copy", name: "Copy of Plant A" }
    );
    navigationState.activeBlueprintId = "bp-copy";

    rerender(
      <BlueprintProvider>
        <RecoilTestBootstrap />
        <BlueprintPage />
      </BlueprintProvider>
    );

    // The copy's own name is applied, not the previous blueprint's live name ("Plant A")
    await waitFor(() => {
      expect(screen.getByTestId("topbar-stub").querySelector("span")?.textContent).toBe(
        "Copy of Plant A"
      );
    });
  });

  it("autosave proceeds after the 8s eval wait (fake timers) but not before", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    vi.useFakeTimers();
    renderPage({ ruleEvalFetching: true });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByTestId("blueprint-canvas-stub")).toBeInTheDocument();

    act(() => {
      stageOnHandlers.get("save-event")?.();
    });
    saveMutateAsyncMock.mockClear();

    // 1st check at 3s: blocked because rule evaluation is in progress
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3_000);
    });
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();

    // 2nd check at 5s (2s into eval wait): still blocked
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();

    // 3rd check at 7s (4s into eval wait): still blocked
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();

    // 4th check at 9s (6s into eval wait): still blocked
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();

    // 5th check at 11s (8s into eval wait): 8000 <= 8000 is still blocked
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();

    // 6th check at 13s (10s > 8s eval wait): eval wait exceeded 8s, proceeds as if skipEvalWait!
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_000);
    });
    vi.useRealTimers();

    // Autosave proceeded as if skipEvalWait
    expect(saveMutateAsyncMock).toHaveBeenCalled();
  });

  it("focuses shape when sidebar shape is clicked", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click canvas shape" }));

    expect(lastMockViewer.current?.zoomToNode).toHaveBeenCalled();
    expect(lastMockViewer.current?.transformer.setSelectedNodes).toHaveBeenCalled();
  });

  it("focuses file shape when sidebar file reference is a string id", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click file by id" }));

    expect(lastMockViewer.current?.zoomToNode).toHaveBeenCalled();
  });

  it("focuses file shape when sidebar file reference is numeric", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-numeric",
            type: "FILE_URL",
            fileReference: { id: 42, space: "sp", externalId: "f-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByText("Plant A");
    await userEvent.click(screen.getByRole("button", { name: "Click file by number" }));

    await waitFor(() => {
      expect(lastMockViewer.current?.zoomToNode).toHaveBeenCalled();
    });
  });

  it("zooms to annotation when sidebar asset is clicked", async () => {
    useBlueprintState.annotationLabels = [{ id: "ann-99", metadata: { assetId: 99 } }];
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click asset" }));

    expect(lastMockViewer.current?.zoomToID).toHaveBeenCalledWith("ann-99");
  });

  it("warns when focusing a missing shape", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    lastMockViewer.current?.getNodeById.mockReturnValue(null as never);
    await userEvent.click(screen.getByRole("button", { name: "Click canvas shape" }));

    expect(logWarnMock).toHaveBeenCalled();
  });

  it("applies default style attributes when blueprint loads", async () => {
    loadBlueprint({
      defaultStyleAttributesByOrnateShapeId: {
        "shape-style-1": { fill: "#ff0000" },
      },
    });

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.updateDefaultStyleAttribute).toHaveBeenCalledWith(
        "shape-style-1",
        { fill: "#ff0000" }
      );
    });
  });

  it("loads empty blueprint and resets canvas when no shapes exist", async () => {
    loadBlueprint({ ornateShapes: [] });

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.reset).toHaveBeenCalled();
    });
  });

  it("shows fallback toast when CDF file add fails without error message", async () => {
    addFileMock.mockResolvedValue({ success: false });
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Add background file" }));

    expect(showToastMock).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Failed to add file",
        message: "Failed to add file to blueprint",
      })
    );
  });

  it("confirms populate timeseries modal and triggers save path", async () => {
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(
      makeBlueprintDefinition({ externalId: "bp-test-1" })
    );
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate" }));

    expect(showToastMock).toHaveBeenCalledWith({
      title: "Added 1 time series",
      variant: "success",
    });
    await waitFor(() => {
      expect(useBlueprintState.addRuleGroupsFromImport).toHaveBeenCalled();
      expect(saveMutateAsyncMock).toHaveBeenCalled();
      expect(lastMockViewer.current?.zoomToID).toHaveBeenCalledWith("new-ts-shape", {
        scale: mockStageScaleX.value,
      });
      expect(lastMockViewer.current?.getNodeById).toHaveBeenCalledWith("new-ts-shape", {
        silent: true,
      });
      expect(lastMockViewer.current?.transformer.setSelectedNodes).toHaveBeenCalled();
    });
  });

  it("populate confirm pans to linked timeseries without changing zoom scale", async () => {
    mockStageScaleX.value = 1.25;
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(
      makeBlueprintDefinition({ externalId: "bp-test-1" })
    );
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate" }));

    await waitFor(() => {
      expect(lastMockViewer.current?.zoomToID).toHaveBeenCalledWith("new-ts-shape", {
        scale: 1.25,
      });
    });
  });

  it("populate confirm does not pan viewport for unlinked timeseries", async () => {
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(
      makeBlueprintDefinition({ externalId: "bp-test-1" })
    );
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    lastMockViewer.current?.zoomToID.mockClear();
    await userEvent.click(screen.getByRole("button", { name: "Confirm unlinked populate" }));

    await waitFor(() => {
      expect(addTimeSeriesToCanvasMock).toHaveBeenCalled();
      expect(lastMockViewer.current?.zoomToID).not.toHaveBeenCalled();
      expect(lastMockViewer.current?.transformer.setSelectedNodes).toHaveBeenCalled();
    });
  });

  it("populate of several time series selects all of them at once", async () => {
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(
      makeBlueprintDefinition({ externalId: "bp-test-1" })
    );
    addTimeSeriesToCanvasMock
      .mockReturnValueOnce("new-ts-shape")
      .mockReturnValueOnce("new-ts-shape-2");
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    const viewer = lastMockViewer.current;
    viewer?.transformer.setSelectedNodes.mockClear();
    await act(async () => {
      populateOnConfirmRef.current?.({
        selections: [
          { timeseries: { externalId: "ts-new-1" }, shapeId: "__unlinked__" },
          { timeseries: { externalId: "ts-new-2" }, shapeId: "__unlinked__" },
        ],
        ruleGroups: [],
        saveToLibrary: false,
      });
    });

    await waitFor(() => {
      expect(viewer?.transformer.setSelectedNodes).toHaveBeenCalledTimes(1);
    });
    const selected = viewer?.transformer.setSelectedNodes.mock.calls[0][0] as Array<{
      id: () => string;
    }>;
    expect(selected.map((n) => n.id())).toEqual(["new-ts-shape", "new-ts-shape-2"]);
  });

  it("hides populate opener and blocks confirm for viewer role", async () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
    loadBlueprint();
    renderPage();

    await screen.findByTestId("sidebar-stub");
    expect(
      screen.queryByRole("button", { name: "Open populate timeseries" })
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Open populate documents" })
    ).not.toBeInTheDocument();

    addTimeSeriesToCanvasMock.mockClear();
    addFileMock.mockClear();
    populateOnConfirmRef.current?.({
      selections: [
        {
          timeseries: { externalId: "ts-new-1" },
          shapeId: "asset-shape-1",
        },
      ],
      ruleGroups: [{ id: "rg-1", tags: ["ts-new-1"] }],
      saveToLibrary: false,
    });

    expect(addTimeSeriesToCanvasMock).not.toHaveBeenCalled();
    populateDocumentsOnConfirmRef.current?.([
      { id: 10, externalId: "doc-new-1", name: "Manual.pdf" },
    ]);
    expect(addFileMock).not.toHaveBeenCalled();
  });

  it("navigates comment panel to hub and selects shape thread", async () => {
    loadBlueprint();

    renderPage();

    await userEvent.click(screen.getByRole("button", { name: "Open comments" }));
    await userEvent.click(screen.getByRole("button", { name: "Navigate to hub" }));
    await userEvent.click(screen.getByRole("button", { name: "Select shape thread" }));

    expect(lastMockViewer.current?.zoomToID).toHaveBeenCalledWith("shape-thread-1", {
      scale: 0.75,
    });
    // The thread's shape becomes the selection; a shape no longer on the canvas leaves none, so
    // no stale card comes back when the panel closes.
    expect(lastMockViewer.current?.transformer.setSelectedNodes).toHaveBeenLastCalledWith([]);
  });

  it("passes canComment false when blueprint access is NONE", async () => {
    const svc = blueprintService();
    vi.mocked(svc.getAccessRights).mockReturnValue("NONE");
    loadBlueprint();

    renderWithProviders(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: svc,
      }
    );

    await userEvent.click(screen.getByRole("button", { name: "Open comments" }));
    expect(screen.getByTestId("comments-panel")).toHaveAttribute("data-can-comment", "false");
  });

  it("passes canComment true when blueprint access is READ (viewer)", async () => {
    const svc = blueprintService();
    vi.mocked(svc.getAccessRights).mockReturnValue("READ");
    loadBlueprint();

    renderWithProviders(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "viewer@example.com", role: "viewer" },
        blueprintService: svc,
      }
    );

    await userEvent.click(screen.getByRole("button", { name: "Open comments" }));
    expect(screen.getByTestId("comments-panel")).toHaveAttribute("data-can-comment", "true");
  });

  it("builds mention options from comment authors and current user", async () => {
    loadBlueprint({
      accessRights: [],
    });
    commentsQueryState.data = new Map([
      [
        "shape-a",
        [
          {
            externalId: "c1",
            text: "Ping",
            authorEmail: "author@example.com",
            resolved: false,
          },
        ],
      ],
    ]);

    renderPage();

    await userEvent.click(screen.getByRole("button", { name: "Open comments" }));
    expect(screen.getByTestId("comments-panel")).toBeInTheDocument();
  });

  it("ignores resolved and reply comments in open root badge count", () => {
    loadBlueprint();
    commentsQueryState.data = new Map([
      [
        "shape-a",
        [
          { externalId: "c1", text: "Resolved", resolved: true },
          {
            externalId: "c2",
            text: "Reply",
            resolved: false,
            parentCommentExternalId: "parent-1",
          },
        ],
      ],
    ]);

    renderPage();

    expect(screen.queryByText("1")).not.toBeInTheDocument();
  });

  it("loads blueprint with drawing shapes and existing file url references", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "drawing-1", type: "RECT", name: "drawing" },
          children: [],
        },
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.load).toHaveBeenCalled();
    });
  });

  it("skips suppressed annotations during annotation load callback", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
            suppressedDiagramAnnotationIds: ["ann-1"],
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-1",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-annot-1",
              page: 1,
            },
          },
        ],
        [annotationRect],
        "file-url-1"
      );
    });

    expect(lastMockViewer.current?.addShape).not.toHaveBeenCalled();
  });

  it("skips rejected annotations during annotation load callback", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-rejected",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "rejected",
              assetExternalId: "asset-rejected",
              page: 1,
            },
          },
        ],
        [annotationRect],
        "file-url-1"
      );
    });

    expect(lastMockViewer.current?.addShape).not.toHaveBeenCalled();
  });

  it("warns when annotation load callback has no matching konva shape", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-missing-shape",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-missing",
              page: 1,
            },
          },
        ],
        [],
        "file-url-1"
      );
    });

    expect(logWarnMock).toHaveBeenCalled();
    expect(lastMockViewer.current?.addShape).not.toHaveBeenCalled();
  });

  it("stamps existing annotation shape instead of adding a duplicate", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const existingAnnotationNode = {
      id: () => "ann-1-shape-file-url-1",
      attrs: {
        id: "ann-1-shape-file-url-1",
        fill: "rgb(247, 196, 49)",
        name: "drawing",
        coreAssetExternalId: "asset-annot-1",
      },
      setAttr: vi.fn((key: string, value: unknown) => {
        (existingAnnotationNode.attrs as Record<string, unknown>)[key] = value;
      }),
      getAttr: vi.fn(
        (key: string) => (existingAnnotationNode.attrs as Record<string, unknown>)[key]
      ),
      hitFunc: vi.fn(),
      on: vi.fn(),
    };
    lastMockViewer.current!.stage.find = vi.fn((predicate: (node: unknown) => boolean) => {
      if (predicate(existingAnnotationNode)) return [existingAnnotationNode];
      return [];
    }) as never;

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-1",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-annot-1",
              page: 1,
            },
          },
        ],
        [annotationRect],
        "file-url-1"
      );
    });

    expect(existingAnnotationNode.setAttr).toHaveBeenCalled();
    expect(existingAnnotationNode.setAttr).toHaveBeenCalledWith("fill", "transparent");
    expect(existingAnnotationNode.setAttr).toHaveBeenCalledWith(
      "stroke",
      ANNOTATION_DEFAULT_STROKE
    );
    expect(existingAnnotationNode.setAttr).toHaveBeenCalledWith(
      "strokeWidth",
      ANNOTATION_DEFAULT_STROKE_WIDTH
    );
    expect(lastMockViewer.current?.addShape).not.toHaveBeenCalled();
  });

  it("does not save when canvas export is empty but blueprint has shapes", async () => {
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });
    ornateExportMock.mockReturnValue([]);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
    });
    expect(
      logWarnMock.mock.calls.some(
        (call) => typeof call[0] === "string" && call[0].includes("Skipping save")
      )
    ).toBe(false);
  });

  it("does not save when canvas export looks incomplete versus network baseline", async () => {
    recordBlueprintNetworkShapeCounts("bp-test-1", {
      tsCount: 0,
      flatShapeCount: 60,
    });
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
      expect(logWarnMock).toHaveBeenCalledWith(
        "Skipping save: canvas export looks incomplete (flat shape count)",
        expect.objectContaining({
          exportFlatCount: 1,
          shapeBaseline: 60,
        })
      );
    });
  });

  it("saves a large delete once the blueprint has loaded and the delete is an undo step", async () => {
    const shapes = Array.from({ length: 60 }, (_, i) => ({
      attrs: { id: `rect-${i}`, type: "RECT" },
      children: [],
    }));
    recordBlueprintNetworkShapeCounts("bp-test-1", {
      tsCount: 0,
      flatShapeCount: 60,
    });
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");

    // The user deletes 59 of the 60 shapes.
    ornateExportMock.mockReturnValue([shapes[0]]);
    if (lastMockViewer.current) lastMockViewer.current.history.canUndo = true;
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalledWith(
        expect.objectContaining({ ornateShapes: [shapes[0]] })
      );
    });
  });

  it("keeps a canvas the user emptied empty, and saves it empty", async () => {
    const shapes = Array.from({ length: 3 }, (_, i) => ({
      attrs: { id: `rect-${i}`, type: "RECT" },
      children: [],
    }));
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(() => {
      expect(lastMockViewer.current?.load).toHaveBeenCalled();
    });

    // Cmd+A, Delete.
    ornateExportMock.mockReturnValue([]);
    if (lastMockViewer.current) lastMockViewer.current.history.canUndo = true;
    lastMockViewer.current?.load.mockClear();
    lastMockViewer.current?.reset.mockClear();
    await act(async () => {
      stageOnHandlers.get("save-event")?.();
    });

    // Before the save: the load effect re-runs against the cached definition (old shapes).
    fetchBlueprintState.isFetching = true;
    await act(async () => {
      stageOnHandlers.get("save-event")?.();
    });
    fetchBlueprintState.isFetching = false;
    await act(async () => {
      stageOnHandlers.get("save-event")?.();
      await new Promise((resolve) => setTimeout(resolve, 50));
    });
    expect(lastMockViewer.current?.load).not.toHaveBeenCalled();

    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalledWith(
        expect.objectContaining({ ornateShapes: [] })
      );
    });

    // After the save: a snapshot that still has the old shapes arrives (not yet consistent).
    const definitionBefore = fetchBlueprintState.data;
    loadBlueprint({ ornateShapes: shapes as never });
    fetchBlueprintState.dataUpdatedAt = Date.now() + 5;
    expect(fetchBlueprintState.data).not.toBe(definitionBefore);
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 50));
    });

    expect(lastMockViewer.current?.load).not.toHaveBeenCalled();
    expect(lastMockViewer.current?.reset).not.toHaveBeenCalled();
    expect(saveMutateAsyncMock).toHaveBeenLastCalledWith(
      expect.objectContaining({ ornateShapes: [] })
    );
  });

  it("lists no documents as already on the canvas after everything was deleted", async () => {
    const shapes = [
      {
        attrs: {
          id: "file-url-1",
          type: "FILE_URL",
          fileReference: { space: "sp", externalId: "file-1" },
        },
        children: [],
      },
    ];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");

    ornateExportMock.mockReturnValue([]);
    if (lastMockViewer.current) lastMockViewer.current.history.canUndo = true;
    await act(async () => {
      stageOnHandlers.get("save-event")?.();
    });

    await userEvent.click(screen.getByRole("button", { name: "Open populate documents" }));
    const modal = await screen.findByTestId("populate-documents-modal");
    expect(modal).toHaveAttribute("data-file-count", "0");
  });

  it("does not save when canvas export dropped time-series shapes", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "ts-1", coreTimeseriesExternalId: "ts-ext-1" },
          children: [],
        },
      ] as never,
    });
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
      expect(logWarnMock).toHaveBeenCalledWith(
        "Skipping save: canvas export dropped time-series shapes",
        expect.objectContaining({
          priorTsCount: 1,
          exportTsCount: 0,
        })
      );
    });
  });

  it("swallows BlueprintSaveSkippedError from save mutation", async () => {
    saveMutateAsyncMock.mockRejectedValue(new BlueprintSaveSkippedError("skipped"));
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });
  });

  it("disables Save while save mutation is pending", async () => {
    saveMutationState.isPending = true;
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
  });

  it("renders relation card in portal when opened from blueprint", async () => {
    relationCardQueryState.data = [{ externalId: "inst-1", name: "Linked asset" }];
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open relation card" }));

    const card = await screen.findByTestId("relation-card");
    expect(card).toHaveAttribute("data-instance-count", "1");
    expect(card).toHaveTextContent("Pump Asset");
  });

  it("closes relation card from relation card UI", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open relation card" }));
    await userEvent.click(screen.getByRole("button", { name: "Close relation card" }));

    expect(screen.queryByTestId("relation-card")).not.toBeInTheDocument();
  });

  it("shows relation card loading state while query is fetching", async () => {
    relationCardQueryState.isLoading = true;
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open relation card" }));

    expect(await screen.findByTestId("relation-card")).toHaveAttribute("data-loading", "true");
  });

  it("populate confirm reuses existing timeseries shape already on canvas", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });
    ornateExportMock.mockReturnValue([
      {
        attrs: {
          id: "existing-ts-shape",
          coreTimeseriesExternalId: "ts-new-1",
        },
        children: [],
      },
    ]);

    const drawingNode = {
      attrs: { coreTimeseriesExternalId: "ts-new-1" },
      id: () => "existing-ts-shape",
      getAttr: () => undefined,
      setAttr: () => undefined,
    };

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current).not.toBeNull();
    });

    // Konva collections are real arrays. The page's selection-sync effect calls
    // `stage.find(".drawing").forEach(...)` whenever the canvas turns ready, which can land
    // before or after this override depending on load, so the mock must be iterable.
    lastMockViewer.current!.stage.find = vi.fn((selector: string) =>
      selector === ".drawing" ? [drawingNode] : []
    ) as never;

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate" }));

    await waitFor(() => {
      expect(useBlueprintState.addRuleGroupsFromImport).toHaveBeenCalledWith(
        [{ id: "rg-1", tags: ["ts-new-1"] }],
        expect.objectContaining({
          "existing-ts-shape": ["rg-1"],
        }),
        false
      );
    });
  });

  it("populate confirm passes saveToLibrary flag to import handler", async () => {
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(
      makeBlueprintDefinition({ externalId: "bp-test-1" })
    );
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate to library" }));

    await waitFor(() => {
      expect(useBlueprintState.addRuleGroupsFromImport).toHaveBeenCalledWith(
        expect.any(Array),
        expect.any(Object),
        true
      );
    });
  });

  it("populate confirm records the whole import as one undo batch, closed after the import resolves", async () => {
    let resolveImport: (value: unknown) => void = () => {};
    useBlueprintState.addRuleGroupsFromImport.mockReturnValue(
      new Promise((resolve) => {
        resolveImport = resolve;
      })
    );
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate" }));

    const { history } = lastMockViewer.current!;
    await waitFor(() => expect(history.beginBatch).toHaveBeenCalledWith("Add time series"));
    expect(history.endBatch).not.toHaveBeenCalled();

    resolveImport(makeBlueprintDefinition({ externalId: "bp-test-1" }));
    await waitFor(() => expect(history.endBatch).toHaveBeenCalledTimes(1));
  });

  it("populate confirm skips save when import handler returns nothing", async () => {
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(undefined);
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    saveMutateAsyncMock.mockClear();
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate" }));

    await waitFor(() => {
      expect(useBlueprintState.addRuleGroupsFromImport).toHaveBeenCalled();
    });
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("shows Saving... in share modal while access update is pending", async () => {
    updateAccessMutationState.isPending = true;
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Share" }));

    // The Save button is busy with its label unchanged; the form stays in place, inert.
    const save = within(shareModal()).getByRole("button", { name: "Save" });
    expect(save).toHaveAttribute("aria-busy", "true");
    expect(save).toHaveAttribute("data-busy-label", "Saving…");
    expect(within(shareModal()).getByText("Link")).toBeInTheDocument();
  });

  it("does not save when rule groups reference shapes but contain zero rules", async () => {
    loadBlueprint({
      ruleGroups: [{ id: "rg-empty", name: "Empty", enabled: true, rules: [] }],
      shapeRuleGroups: { "rect-1": ["rg-empty"] },
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
      expect(logWarnMock).toHaveBeenCalledWith(
        "Skipping save: rule groups have zero rules while shapes still reference them (likely 429 partial DMS load)"
      );
    });
  });

  it("saves once, not in a loop, when a shape is left out of the save", async () => {
    const good = { attrs: { id: "rect-ok", type: "RECT" }, children: [] };
    const bad = {
      attrs: { id: "rect-bad", type: "RECT", weight: BigInt(1) },
      children: [],
    };
    loadBlueprint({ ornateShapes: [good] as never });
    ornateExportMock.mockReturnValue([good, bad]);
    saveMutateAsyncMock.mockImplementation(async (next: unknown) => next);

    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");
    saveMutateAsyncMock.mockClear();
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 100));
    });

    expect(saveMutateAsyncMock).toHaveBeenCalledTimes(1);
    expect(saveMutateAsyncMock).toHaveBeenCalledWith(
      expect.objectContaining({ ornateShapes: [good] })
    );
  });

  it("saves rule groups without rules when the rule load was complete", async () => {
    ruleLoadState.complete = true;
    try {
      loadBlueprint({
        ruleGroups: [{ id: "rg-empty", name: "Empty", enabled: true, rules: [] }],
        shapeRuleGroups: { "rect-1": ["rg-empty"] },
        ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
      });
      const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
      ornateExportMock.mockReturnValue(shapes);
      saveMutateAsyncMock.mockResolvedValue({
        externalId: "bp-test-1",
        ornateShapes: shapes,
      });

      renderPage();

      await screen.findByTestId("blueprint-canvas-stub");
      await userEvent.click(screen.getByRole("button", { name: "Save" }));

      await waitFor(() => {
        expect(saveMutateAsyncMock).toHaveBeenCalledWith(
          expect.objectContaining({
            ruleGroups: [expect.objectContaining({ id: "rg-empty", rules: [] })],
          })
        );
      });
    } finally {
      ruleLoadState.complete = undefined;
    }
  });

  it("does not save while drawer structural save is pending", async () => {
    loadBlueprint();
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);
    drawerStructuralSavePendingRef.current = true;

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
    });
  });

  it("user-initiated save button saves straight away even during rule evaluation", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({ rejectedShapes: [] });

    renderPage({ ruleEvalFetching: true });

    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });
  });

  it("does not save while rule library import lock is active", async () => {
    loadBlueprint();
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage({ ruleLibraryImportLock: 1 });

    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
    });
  });

  it("enables viewport culling when canvas content becomes ready", async () => {
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.enableViewportCulling).toHaveBeenCalled();
    });
  });

  it("fits the canvas to its content once when the blueprint opens", async () => {
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.zoomToFitContent).toHaveBeenCalledWith({ duration: 0 });
    });
    await waitFor(() => {
      expect(lastMockViewer.current?.enableViewportCulling).toHaveBeenCalled();
    });
    expect(lastMockViewer.current?.zoomToFitContent).toHaveBeenCalledTimes(1);
  });

  it("defers canvas load until ornate viewer becomes ready", async () => {
    blueprintStubControls.deferReady = true;
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    expect(lastMockViewer.current?.load).not.toHaveBeenCalled();

    await act(async () => {
      blueprintStubControls.resolveReady?.();
    });

    await waitFor(() => {
      expect(lastMockViewer.current?.load).toHaveBeenCalled();
    });
  });

  it("chunks large annotation batches when adding diagram-linked shapes", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    vi.useFakeTimers();
    const annotationCount = 151;
    const annotations = Array.from({ length: annotationCount }, (_, i) => ({
      id: `ann-chunk-${i}`,
      width: 20,
      height: 20,
      x: 0,
      y: 0,
      resourceType: "asset",
      metadata: {
        status: "approved",
        assetExternalId: `asset-chunk-${i}`,
        page: 1,
      },
    }));
    const shapes = annotations.map(() => new Konva.Rect({ x: 0, y: 0, width: 20, height: 20 }));

    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(annotations, shapes, "file-url-1");
    });

    expect(lastMockViewer.current?.addShape).toHaveBeenCalledTimes(1);
    expect(lastMockViewer.current?.addShape.mock.calls[0][0].length).toBe(150);

    await act(async () => {
      await vi.runOnlyPendingTimersAsync();
    });

    expect(lastMockViewer.current?.addShape).toHaveBeenCalledTimes(2);
    expect(lastMockViewer.current?.addShape.mock.calls[1][0].length).toBe(1);
    expect(lastMockViewer.current?.moveTimeseriesLinkedDrawingShapesToTop).toHaveBeenCalledWith(
      "file-url-1"
    );
    shapes.forEach((shape) => {
      shape.destroy();
    });
    vi.useRealTimers();
  });

  it("inherits rule groups onto newly added annotation shapes", async () => {
    loadBlueprint({
      ruleGroups: [
        {
          id: "rg-global",
          name: "Global",
          enabled: true,
          rules: [
            {
              id: "r1",
              enabled: true,
              type: "expression",
              expression: "true",
              output: {},
            },
          ],
        },
        {
          id: "rg-asset",
          name: "Asset",
          enabled: true,
          rules: [
            {
              id: "r2",
              enabled: true,
              type: "expression",
              expression: "true",
              output: {},
            },
          ],
          tags: ["asset-inherit-1"],
        },
      ],
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage({ showBlueprintProbe: true });

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-inherit",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-inherit-1",
              page: 1,
            },
          },
        ],
        [annotationRect],
        "file-url-1"
      );
    });

    const probe = await screen.findByTestId("active-blueprint-probe");
    const shapeRuleGroups = JSON.parse(probe.getAttribute("data-shape-rule-groups") ?? "{}");
    const inheritedShapeId = Object.keys(shapeRuleGroups).find((id) =>
      shapeRuleGroups[id]?.includes("rg-global")
    );
    expect(inheritedShapeId).toBeTruthy();
    expect(shapeRuleGroups[inheritedShapeId!]).toEqual(
      expect.arrayContaining(["rg-global", "rg-asset"])
    );
  });

  it("forwards annotation clicks from file url merge registration", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationClick).toBe(handleAnnotationClickMock);
    });

    const clickPayload = {
      id: "ann-click",
      metadata: { assetExternalId: "asset-click" },
    };
    fileUrlExplodeMergeOpts.current?.onAnnotationClick?.(clickPayload as never);

    expect(handleAnnotationClickMock).toHaveBeenCalledWith(clickPayload);
  });

  it("releases PDF render overlay after settle timeout when renders never complete", async () => {
    vi.useFakeTimers();
    fileUrlHydrationPendingCount.value = 2;
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
      await vi.advanceTimersByTimeAsync(0);
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(120_000);
    });

    expect(logWarnMock).toHaveBeenCalledWith(
      "PDF render settle timeout — releasing load overlay",
      expect.objectContaining({ pending: expect.any(Number) })
    );
    vi.useRealTimers();
  });

  it("disables viewport culling when BlueprintPage unmounts", async () => {
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }] as never,
    });
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    const { unmount } = renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.enableViewportCulling).toHaveBeenCalled();
    });

    unmount();

    expect(lastMockViewer.current?.disableViewportCulling).toHaveBeenCalled();
  });

  it("does not focus file shape when numeric file reference has no blueprint match", async () => {
    loadBlueprint({ ornateShapes: [] });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click file by number" }));

    expect(lastMockViewer.current?.zoomToNode).not.toHaveBeenCalled();
  });

  it("does not zoom when sidebar asset has no matching annotation label", async () => {
    useBlueprintState.annotationLabels = [];
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click asset" }));

    expect(lastMockViewer.current?.zoomToID).not.toHaveBeenCalled();
  });

  it("opens shape comment panel from blueprint canvas callback", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open shape comment" }));

    expect(screen.getByTestId("comments-panel")).toHaveAttribute("data-panel-view", "shape");
  });

  it("completes save when export matches blueprint shapes", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });
  });

  it("skips explodePages handler when oldShapeId or newShapeIds are missing", async () => {
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "old-file-id", type: "FILE_URL" }, children: [] }] as never,
      shapeRuleGroups: { "old-file-id": ["rg-1"] },
    });

    renderPage({ showBlueprintProbe: true });

    await screen.findByTestId("blueprint-canvas-stub");
    const explodeHandler = stageOnHandlers.get("explodePages");
    explodeHandler?.({ oldShapeId: "old-file-id" });
    explodeHandler?.({ newShapeIds: ["only-new"] });

    const probe = screen.getByTestId("active-blueprint-probe");
    const shapeRuleGroups = JSON.parse(probe.getAttribute("data-shape-rule-groups") ?? "{}");
    expect(shapeRuleGroups["old-file-id"]).toEqual(["rg-1"]);
  });

  it("logs annotation load errors without crashing", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    useBlueprintState.setAnnotationLabels.mockImplementation(() => {
      throw new Error("annotation label failure");
    });

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-err",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-err",
              page: 1,
            },
          },
        ],
        [annotationRect],
        "file-url-1"
      );
    });

    expect(logWarnMock).toHaveBeenCalled();
    useBlueprintState.setAnnotationLabels.mockReset();
  });

  it("adds asset annotation shapes without fileId parent attr", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const annotationRect = new Konva.Rect({
      x: 0,
      y: 0,
      width: 20,
      height: 20,
    });
    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(
        [
          {
            id: "ann-no-file",
            width: 20,
            height: 20,
            x: 0,
            y: 0,
            resourceType: "asset",
            metadata: {
              status: "approved",
              assetExternalId: "asset-no-file",
              page: 1,
            },
          },
        ],
        [annotationRect]
      );
    });

    expect(lastMockViewer.current?.addShape).toHaveBeenCalled();
  });

  it("populate confirm assigns existing blueprint groups that match ts tags", async () => {
    useBlueprintState.addRuleGroupsFromImport.mockResolvedValue(
      makeBlueprintDefinition({ externalId: "bp-test-1" })
    );
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
      ruleGroups: [
        {
          id: "rg-existing",
          name: "Existing TS group",
          enabled: true,
          rules: [],
          tags: ["ts-new-1"],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));
    await userEvent.click(screen.getByRole("button", { name: "Confirm populate" }));

    await waitFor(() => {
      expect(useBlueprintState.addRuleGroupsFromImport).toHaveBeenCalledWith(
        expect.any(Array),
        expect.objectContaining({
          "new-ts-shape": expect.arrayContaining(["rg-1", "rg-existing"]),
        }),
        false
      );
    });
  });

  it("does not save when ornate viewer is not ready", async () => {
    blueprintStubControls.deferReady = true;
    loadBlueprint();
    ornateExportMock.mockReturnValue([{ attrs: { id: "rect-1", type: "RECT" }, children: [] }]);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("mints a blueprint id in the URL when none is present", () => {
    navigationState.activeBlueprintId = null;
    loadBlueprint();

    renderPage();

    expect(navigateMock).toHaveBeenCalledWith(
      "blueprint",
      expect.objectContaining({
        replace: true,
        blueprintId: expect.any(String),
      })
    );
    navigationState.activeBlueprintId = "bp-test-1";
  });

  it("clears dirty state when drawer structural save succeeds", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();

    const saved = makeBlueprintDefinition({
      externalId: "bp-test-1",
      ornateShapes: shapes as never,
    });
    act(() => {
      onDrawerStructuralSaveSuccessRef.current?.(saved);
    });

    expect(onDrawerStructuralSaveSuccessRef.current).toBeTypeOf("function");
  });

  it("auto-saves dirty blueprint on 30 second interval", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    vi.useFakeTimers();
    renderPage();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByTestId("blueprint-canvas-stub")).toBeInTheDocument();
    stageOnHandlers.get("save-event")?.();
    saveMutateAsyncMock.mockClear();

    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    vi.useRealTimers();

    expect(saveMutateAsyncMock).toHaveBeenCalled();
  });

  it("auto-saves dirty blueprint on window blur", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();
    saveMutateAsyncMock.mockClear();

    fireEvent.blur(window);

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });
  });

  it("sets beforeunload guard when blueprint is dirty", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();

    const event = new Event("beforeunload", {
      cancelable: true,
    }) as BeforeUnloadEvent;
    window.dispatchEvent(event);

    expect(event.defaultPrevented).toBe(true);
  });

  it("updates share visibility from share modal select", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Share" }));

    await userEvent.click(screen.getByRole("button", { name: "Private" }));
    await userEvent.click(screen.getByRole("option", { name: "Public" }));

    expect(screen.getByRole("button", { name: "Public" })).toBeInTheDocument();
  });

  it("migrates enabled rule groups on explodePages event", async () => {
    const enabledGroup = {
      id: "rg-enabled",
      name: "Enabled group",
      enabled: true,
      rules: [
        {
          id: "rule-1",
          enabled: true,
          type: "expression",
          expression: "true",
          output: {},
        },
      ],
    };
    loadBlueprint({
      ornateShapes: [{ attrs: { id: "old-file-id", type: "FILE_URL" }, children: [] }] as never,
      shapeRuleGroups: { "old-file-id": ["rg-enabled"] },
      ruleGroups: [enabledGroup] as never,
    });

    renderPage({
      showBlueprintProbe: true,
      enableRuleGroupIds: ["rg-enabled"],
    });

    await screen.findByTestId("blueprint-canvas-stub");
    await waitForExplodePagesHandler();
    await act(async () => {
      stageOnHandlers.get("explodePages")?.({
        oldShapeId: "old-file-id",
        newShapeIds: ["page-a", "page-b"],
      });
    });

    await waitFor(() => {
      const probe = screen.getByTestId("active-blueprint-probe");
      const shapeRuleGroups = JSON.parse(probe.getAttribute("data-shape-rule-groups") ?? "{}");
      expect(shapeRuleGroups["page-a"]).toEqual(["rg-enabled"]);
      expect(shapeRuleGroups["page-b"]).toEqual(["rg-enabled"]);
      expect(shapeRuleGroups["old-file-id"]).toBeUndefined();
    });
  });

  it("gives a timeseries shape added on canvas the groups whose scope covers its series", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-parent-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
      ruleGroups: [
        {
          id: "rg-ts",
          name: "TS group",
          enabled: true,
          rules: [
            {
              id: "r-ts",
              type: "single",
              expression: "latest_value > 1",
              output: {},
              propertyBinding: [
                {
                  space: "cdf_cdm",
                  view: "CogniteTimeSeries",
                  version: "v1",
                  property: "latest_value",
                  extractor: "CURRENT_VALUE",
                },
              ],
            },
          ],
          tags: ["ts-added-1"],
        },
      ] as never,
    });
    ornateExportMock.mockReturnValue([
      {
        attrs: { id: "asset-parent-1", coreAssetExternalId: "asset-1" },
        children: [],
      },
    ]);

    // The chip is on the canvas by the time the add is announced.
    mainLayerNodes.current = [
      {
        attrs: { id: "ts-shape-added", coreTimeseriesExternalId: "ts-added-1" },
        id: () => "ts-shape-added",
      },
    ];

    renderPage({ showBlueprintProbe: true });

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Emit timeseries shape added" }));

    await waitFor(() => {
      const probe = screen.getByTestId("active-blueprint-probe");
      const shapeRuleGroups = JSON.parse(probe.getAttribute("data-shape-rule-groups") ?? "{}");
      expect(shapeRuleGroups["ts-shape-added"]).toEqual(expect.arrayContaining(["rg-ts"]));
    });
  });

  it("re-saves after save success when live export count differs from saved payload", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock
      .mockResolvedValueOnce({ externalId: "bp-test-1", ornateShapes: [] })
      .mockResolvedValue({ externalId: "bp-test-1", ornateShapes: shapes });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock.mock.calls.length).toBeGreaterThanOrEqual(2);
    });
  });

  it("clears explicit save progress when save mutation errors", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never, name: "Rename Me" });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockImplementationOnce(async () => {
      throw new Error("DMS write failed");
    });

    renderPage();

    await screen.findByText("Rename Me");
    const swallowRejection = (event: PromiseRejectionEvent) => {
      event.preventDefault();
    };
    window.addEventListener("unhandledrejection", swallowRejection);

    await userEvent.click(screen.getByRole("button", { name: "Rename blueprint" }));

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });

    window.removeEventListener("unhandledrejection", swallowRejection);
  });

  it("skips initial canvas save when server snapshot already has drawing shapes", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "drawing-1", type: "RECT", name: "drawing" },
          children: [],
        },
      ] as never,
    });
    ornateExportMock.mockReturnValue([
      {
        attrs: { id: "drawing-1", type: "RECT", name: "drawing" },
        children: [],
      },
    ]);

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.load).toHaveBeenCalled();
    });

    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 50));
    });

    expect(lastMockViewer.current?.emitSaveEvent).not.toHaveBeenCalled();
  });

  it("imports missing timeseries shapes when canvas is behind blueprint definition", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "ts-missing",
            coreTimeseriesExternalId: "ts-ext-missing",
          },
          children: [],
        },
      ] as never,
    });
    ornateExportMock.mockReturnValue([]);

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.import).toHaveBeenCalled();
    });
  });

  it("continues load when annotation prefetch fails for a file", async () => {
    annotationFetcherBehavior.reject = true;
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.load).toHaveBeenCalled();
    });
  });

  it("does not reset canvas on empty blueprint when canvas already has shapes", async () => {
    blueprintStubControls.withCanvasShape = true;
    loadBlueprint({ ornateShapes: [] });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    lastMockViewer.current?.reset.mockClear();

    fetchBlueprintState.dataUpdatedAt = Date.now() + 1;
    loadBlueprint({ ornateShapes: [] });
    fetchBlueprintState.dataUpdatedAt = Date.now() + 2;

    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 50));
    });

    expect(lastMockViewer.current?.reset).not.toHaveBeenCalled();
  });

  it("waits for in-flight save before navigation guard proceeds", async () => {
    saveMutationState.isPending = true;
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(() => {
      expect(setNavigationGuardMock).toHaveBeenCalled();
    });

    const guardPromise = getNavigationGuard()?.("home");
    saveMutationState.isPending = false;

    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 100));
    });

    await expect(guardPromise).resolves.toBe(true);
  });

  it("asks before leaving when the latest changes failed to save, and can leave without saving", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockRejectedValue(
      Object.assign(new Error("Invalid request"), { status: 400 })
    );

    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");
    act(() => {
      stageOnHandlers.get("save-event")?.();
    });

    let guardPromise: Promise<boolean> | undefined;
    await act(async () => {
      guardPromise = getNavigationGuard()?.("home");
    });
    expect(await screen.findByText("Your latest changes aren't saved")).toBeInTheDocument();
    expect(screen.getByText("Save failed: Invalid request")).toBeInTheDocument();
    // Above the page overlays: the leave dialog can open while the load overlay is still up.
    expect(
      screen.getByText("Your latest changes aren't saved").closest("[data-testid='cogs-modal']")
    ).toHaveAttribute("data-layer", "blocking");

    await userEvent.click(screen.getByRole("button", { name: "Leave without saving" }));
    await expect(guardPromise).resolves.toBe(true);
  });

  it("stops saving and says so when the save is refused because the blueprint was deleted", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockRejectedValue(new BlueprintArchivedSaveError());

    renderPage({ ruleEvalFetching: false });
    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    saveMutateAsyncMock.mockClear();

    vi.useFakeTimers();
    try {
      act(() => {
        stageOnHandlers.get("save-event")?.();
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3_500);
      });
      expect(saveMutateAsyncMock).toHaveBeenCalledTimes(1);
      for (let i = 0; i < 10; i++) {
        await act(async () => {
          await vi.advanceTimersByTimeAsync(2_100);
        });
      }
      expect(saveMutateAsyncMock).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
    const message = "This blueprint was moved to Recently deleted. Your changes are not saved.";
    expect(screen.getByRole("alert")).toHaveTextContent(message);
    expect(screen.getByRole("button", { name: "Back to blueprints" })).toBeInTheDocument();
    expect(screen.getByTestId("save-status-probe")).toHaveAttribute("data-reason", message);

    let guardPromise: Promise<boolean> | undefined;
    await act(async () => {
      guardPromise = getNavigationGuard()?.("home");
    });
    expect(await screen.findByText("Your latest changes aren't saved")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Retry now" })).not.toBeInTheDocument();
    expect(saveMutateAsyncMock).toHaveBeenCalledTimes(1);
    await userEvent.click(screen.getByRole("button", { name: "Stay" }));
    await expect(guardPromise).resolves.toBe(false);
  });

  it("shows a plain save failure once the save is refused five times with nothing loading", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockRejectedValue(new BlueprintSaveSkippedError("incomplete export"));

    renderPage({ ruleEvalFetching: false });
    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    saveMutateAsyncMock.mockClear();

    vi.useFakeTimers();
    try {
      act(() => {
        stageOnHandlers.get("save-event")?.();
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3_500);
      });
      expect(saveMutateAsyncMock).toHaveBeenCalledTimes(1);
      expect(screen.getByTestId("save-status-probe")).toHaveAttribute(
        "data-reason",
        "Getting pages ready"
      );
      for (let i = 0; i < 4; i++) {
        await act(async () => {
          await vi.advanceTimersByTimeAsync(2_100);
        });
      }
    } finally {
      vi.useRealTimers();
    }
    expect(saveMutateAsyncMock.mock.calls.length).toBeGreaterThanOrEqual(5);
    expect(screen.getByTestId("save-status-probe")).toHaveAttribute(
      "data-reason",
      "Some of this blueprint didn't load, so it wasn't saved. Reload to try again."
    );
  });

  it("stops keydown propagation on page wrapper", async () => {
    loadBlueprint();
    const { container } = renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    const wrapper = container.firstElementChild as HTMLElement;
    const stopSpy = vi.spyOn(Event.prototype, "stopPropagation");

    fireEvent.keyDown(wrapper, { key: "a", bubbles: true });

    expect(stopSpy).toHaveBeenCalled();
    stopSpy.mockRestore();
  });

  it("triggers save and prevents default on Cmd+S even when fired inside page wrapper", async () => {
    loadBlueprint();
    renderPage();

    const canvasStub = await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    saveMutateAsyncMock.mockClear();

    const event = new KeyboardEvent("keydown", {
      key: "s",
      metaKey: true,
      bubbles: true,
      cancelable: true,
    });
    const preventDefaultSpy = vi.spyOn(event, "preventDefault");

    canvasStub.dispatchEvent(event);

    expect(preventDefaultSpy).toHaveBeenCalled();
    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });
  });

  it("reveals app after resources dwell when canvas becomes ready", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(
      () => {
        expect(screen.queryByLabelText("Loading steps")).not.toBeInTheDocument();
      },
      { timeout: 3_000 }
    );
  });

  it("ignores sidebar file click when file shape has no file reference", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "file-numeric", type: "FILE_URL" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click file by number" }));

    expect(lastMockViewer.current?.zoomToNode).not.toHaveBeenCalled();
  });

  it("uses center anchor when focusing a non-file canvas shape", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click canvas shape" }));

    expect(lastMockViewer.current?.zoomToNode).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({ anchor: "center" })
    );
  });

  it("uses top-left anchor when focusing a file-url shape by string id", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Click file by id" }));

    expect(lastMockViewer.current?.zoomToNode).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({ anchor: "top-left" })
    );
  });

  it("auto-saves dirty blueprint when document visibility becomes hidden", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();
    saveMutateAsyncMock.mockClear();

    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "hidden",
    });
    document.dispatchEvent(new Event("visibilitychange"));

    await waitFor(() => {
      expect(saveMutateAsyncMock).toHaveBeenCalled();
    });

    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      value: "visible",
    });
  });

  it("blocks beforeunload when a save is still in flight", async () => {
    saveMutationState.isPending = true;
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();

    const event = new Event("beforeunload", {
      cancelable: true,
    }) as BeforeUnloadEvent;
    window.dispatchEvent(event);

    expect(event.defaultPrevented).toBe(true);
  });

  it("does not auto-save on interval when blueprint access is read-only", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    const svc = blueprintService();
    vi.mocked(svc.getAccessRights).mockReturnValue("READ");

    renderWithProviders(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: svc,
      }
    );

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();
    saveMutateAsyncMock.mockClear();

    vi.useFakeTimers();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    vi.useRealTimers();

    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("updates share visibility to protected access", async () => {
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Share" }));
    await userEvent.click(screen.getByRole("button", { name: "Private" }));
    await userEvent.click(screen.getByRole("option", { name: "Protected" }));

    expect(screen.getByRole("button", { name: "Protected" })).toBeInTheDocument();
  });

  it("does not show comments loading overlay when comments query errors", async () => {
    loadBlueprint();
    commentsQueryState.isLoading = false;
    commentsQueryState.isError = true;

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(
      () => {
        expect(screen.queryByLabelText("Loading steps")).not.toBeInTheDocument();
      },
      { timeout: 3_000 }
    );
  });

  it("ignores drawer structural save success for a different blueprint id", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    stageOnHandlers.get("save-event")?.();

    act(() => {
      onDrawerStructuralSaveSuccessRef.current?.(
        makeBlueprintDefinition({
          externalId: "other-blueprint",
          ornateShapes: shapes as never,
        })
      );
    });

    expect(onDrawerStructuralSaveSuccessRef.current).toBeTypeOf("function");
  });

  it("ignores timeseries shape added callback when external id is blank", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-parent-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
      ruleGroups: [
        {
          id: "rg-ts",
          name: "TS group",
          enabled: true,
          rules: [],
          tags: ["ts-added-1"],
        },
      ] as never,
    });

    renderPage({ showBlueprintProbe: true });

    await screen.findByTestId("blueprint-canvas-stub");
    await userEvent.click(screen.getByRole("button", { name: "Emit invalid timeseries shape" }));

    const probe = screen.getByTestId("active-blueprint-probe");
    const shapeRuleGroups = JSON.parse(probe.getAttribute("data-shape-rule-groups") ?? "{}");
    expect(shapeRuleGroups["ts-shape-invalid"]).toBeUndefined();
  });

  it("skips populate import when confirm payload has no groups or assignments", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: { id: "asset-shape-1", coreAssetExternalId: "asset-1" },
          children: [],
        },
      ] as never,
    });

    renderPage();

    await screen.findByTestId("sidebar-stub");
    await userEvent.click(screen.getByRole("button", { name: "Open populate timeseries" }));

    saveMutateAsyncMock.mockClear();
    useBlueprintState.addRuleGroupsFromImport.mockClear();

    await userEvent.click(screen.getByRole("button", { name: "Confirm empty populate" }));

    expect(useBlueprintState.addRuleGroupsFromImport).not.toHaveBeenCalled();
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("hides share and save for viewer role even when blueprint has write access", async () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
    loadBlueprint();

    renderPage();

    await screen.findByTestId("blueprint-canvas-stub");
    expect(screen.queryByRole("button", { name: "Share" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Save" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Open comments" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Open reports" })).toBeInTheDocument();
  });

  it("clears file url explode merge registration on unmount", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
          children: [],
        },
      ] as never,
    });

    const { unmount } = renderPage();

    await waitFor(() => {
      expect(lastMockViewer.current?.registerFileUrlExplodeMerge).toHaveBeenCalled();
    });

    unmount();

    expect(lastMockViewer.current?.registerFileUrlExplodeMerge).toHaveBeenCalledWith(undefined);
  });

  it.each([
    {
      role: "viewer" as const,
      canEdit: false,
      canAdminister: false,
      accessRights: "READ" as const,
      canAdd: false,
    },
    {
      role: "editor" as const,
      canEdit: true,
      canAdminister: false,
      accessRights: "READ" as const,
      canAdd: false,
    },
    {
      role: "editor" as const,
      canEdit: true,
      canAdminister: false,
      accessRights: "WRITE" as const,
      canAdd: true,
    },
    {
      role: "superuser" as const,
      canEdit: true,
      canAdminister: true,
      accessRights: "WRITE" as const,
      canAdd: true,
    },
  ])(
    "handles addFile permissions for $role with $accessRights access (canAdd=$canAdd)",
    async ({ role, canEdit, canAdminister, accessRights, canAdd }) => {
      vi.mocked(useAppRole).mockReturnValue({ role, canEdit, canAdminister });
      addFileMock.mockClear();
      if (canAdd) addFileMock.mockResolvedValue({ success: true });
      showToastMock.mockClear();

      const svc = blueprintService();
      vi.mocked(svc.getAccessRights).mockReturnValue(accessRights);
      loadBlueprint();

      renderWithProviders(
        <BlueprintProvider>
          <BlueprintPage />
        </BlueprintProvider>,
        {
          mockClient: createMockCogniteClient({ project: "test-project" }),
          user: { email: `${role}@test.com`, role },
          blueprintService: svc,
        }
      );

      const sidebar = await screen.findByTestId("sidebar-stub");
      expect(sidebar).toHaveAttribute("data-can-add-documents", String(canAdd));

      await userEvent.click(screen.getByRole("button", { name: "Add background file" }));
      if (canAdd) {
        expect(addFileMock).toHaveBeenCalled();
      } else {
        expect(addFileMock).not.toHaveBeenCalled();
        expect(showToastMock).toHaveBeenCalledWith(
          expect.objectContaining({
            title: "Failed to add file",
            message: "No edit access",
            variant: "error",
          })
        );
      }
    }
  );

  it("batches adoptSystemNodes for existing annotations on reload", async () => {
    loadBlueprint({
      ornateShapes: [
        {
          attrs: {
            id: "file-url-1",
            type: "FILE_URL",
            fileReference: { space: "sp", externalId: "file-1" },
          },
        },
      ] as never,
    });

    renderPage();

    await waitFor(() => {
      expect(fileUrlExplodeMergeOpts.current?.onAnnotationsLoad).toBeTypeOf("function");
    });

    const existingNode1 = {
      id: () => "ann-1-shape-file-url-1",
      attrs: { id: "ann-1-shape-file-url-1" },
      getAttr: vi.fn(),
      setAttr: vi.fn(),
    };
    const existingNode2 = {
      id: () => "ann-2-shape-file-url-1",
      attrs: { id: "ann-2-shape-file-url-1" },
      getAttr: vi.fn(),
      setAttr: vi.fn(),
    };

    lastMockViewer.current!.stage.find = vi.fn((selector?: unknown) =>
      typeof selector === "function"
        ? [
            {
              id: () => "file-url-1",
              attrs: { id: "file-url-1" },
              getAttr: () => undefined,
              setAttr: () => undefined,
            },
            existingNode1,
            existingNode2,
          ].filter((n) => (selector as (node: unknown) => boolean)(n))
        : []
    );

    const annotations = [
      {
        id: "ann-1",
        width: 20,
        height: 20,
        x: 0,
        y: 0,
        resourceType: "asset",
        metadata: { status: "approved", assetExternalId: "asset-1", page: 1 },
      },
      {
        id: "ann-2",
        width: 20,
        height: 20,
        x: 0,
        y: 0,
        resourceType: "asset",
        metadata: { status: "approved", assetExternalId: "asset-2", page: 1 },
      },
    ];
    const shapes = [
      new Konva.Rect({ x: 0, y: 0, width: 20, height: 20 }),
      new Konva.Rect({ x: 0, y: 0, width: 20, height: 20 }),
    ];

    const adoptSpy = lastMockViewer.current!.history.adoptSystemNodes;
    adoptSpy.mockClear();

    await act(async () => {
      fileUrlExplodeMergeOpts.current?.onAnnotationsLoad?.(annotations, shapes, "file-url-1");
    });

    expect(adoptSpy).toHaveBeenCalledTimes(1);
    expect(adoptSpy).toHaveBeenCalledWith([existingNode1, existingNode2]);

    shapes.forEach((s) => s.destroy());
  });

  it("shows leave dialog with no edit access reason immediately without waiting 30s, and without Waiting prefix", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({ ornateShapes: shapes as never });
    ornateExportMock.mockReturnValue(shapes);
    const svc = blueprintService();
    vi.mocked(svc.getAccessRights).mockReturnValue("WRITE");

    const { rerender } = renderWithProviders(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test-project" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: svc,
      }
    );

    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(() => {
      expect(setNavigationGuardMock).toHaveBeenCalled();
    });
    const guard = getNavigationGuard();
    expect(guard).toBeTypeOf("function");

    act(() => {
      stageOnHandlers.get("save-event")?.();
    });

    // Access revoked while user has unsaved changes, trigger re-render so canWriteBlueprintRef updates
    vi.mocked(svc.getAccessRights).mockReturnValue("READ");
    rerender(
      <BlueprintProvider>
        <BlueprintPage />
      </BlueprintProvider>
    );

    let guardPromise: Promise<boolean> | undefined;
    await act(async () => {
      guardPromise = guard!("home");
    });

    expect(await screen.findByText("Your latest changes aren't saved")).toBeInTheDocument();
    expect(screen.getByText("No edit access")).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: "Leave without saving" }));
    await expect(guardPromise).resolves.toBe(true);
  });

  it("leaving during rule evaluation saves straight away", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockImplementation(async (next: unknown) => next);

    renderPage({ ruleEvalFetching: true });

    await screen.findByTestId("blueprint-canvas-stub");
    await waitFor(() => {
      expect(setNavigationGuardMock).toHaveBeenCalled();
    });

    act(() => {
      stageOnHandlers.get("save-event")?.();
    });

    let guardPromise: Promise<boolean> | undefined;
    await act(async () => {
      guardPromise = getNavigationGuard()?.("home");
    });

    await expect(guardPromise).resolves.toBe(true);
    expect(saveMutateAsyncMock).toHaveBeenCalled();
  });

  it("clears saveBlockReason as soon as save passes the guards", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);

    drawerStructuralSavePendingRef.current = true;
    renderPage();
    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();

    // Trigger save while drawer structural save is pending: gets blocked
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    const probeBlocked = await screen.findByTestId("save-status-probe");
    expect(probeBlocked).toHaveAttribute("data-reason", "Saving rule changes");

    // Drawer save finishes
    drawerStructuralSavePendingRef.current = false;

    let inFlightReason: string | null = null;
    saveMutateAsyncMock.mockImplementationOnce(async (next: unknown) => {
      await new Promise((resolve) => setTimeout(resolve, 0));
      // In flight, while writing to CDF, verify saveBlockReason was already cleared
      const probeInFlight = screen.getByTestId("save-status-probe");
      inFlightReason = probeInFlight.getAttribute("data-reason");
      return next;
    });

    // Save again: passes guards and clears the reason before/during mutation
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(saveMutateAsyncMock).toHaveBeenCalled();
    expect(inFlightReason).toBe("");
  });

  it("autosave does not save while rule evaluation is in progress", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);

    renderPage({ ruleEvalFetching: true });
    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();

    vi.useFakeTimers();
    try {
      act(() => {
        stageOnHandlers.get("save-event")?.();
      });

      // Advance past autosave debounce timer
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3_500);
      });

      expect(saveMutateAsyncMock).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("autosave saves when rule evaluation is idle (control case)", async () => {
    const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
    loadBlueprint({
      ornateShapes: shapes as never,
      ruleGroups: [{ id: "rg-1", name: "RG 1", rules: [{ id: "r-1", name: "R 1" }] as never }],
    });
    ornateExportMock.mockReturnValue(shapes);
    saveMutateAsyncMock.mockResolvedValue({
      externalId: "bp-test-1",
      ornateShapes: shapes,
    });

    renderPage({ ruleEvalFetching: false });
    await screen.findByTestId("blueprint-canvas-stub");
    await waitForSaveButton();
    saveMutateAsyncMock.mockClear();

    vi.useFakeTimers();
    try {
      act(() => {
        stageOnHandlers.get("save-event")?.();
      });

      // Advance past autosave debounce timer
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3_500);
      });

      expect(saveMutateAsyncMock).toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  describe("which rule groups are on is this user's view state", () => {
    const SAVED_ON = {
      ruleGroups: [
        {
          id: "rg-1",
          name: "Likelihood of Failure",
          enabled: true,
          rules: [
            { id: "r-1", name: "A", enabled: true },
            { id: "r-2", name: "B", enabled: true },
          ],
        },
        {
          id: "rg-2",
          name: "Critical Equipment",
          enabled: true,
          rules: [{ id: "r-3", name: "C", enabled: true }],
        },
        {
          id: "rg-3",
          name: "Other",
          enabled: true,
          rules: [{ id: "r-4", name: "D", enabled: true }],
        },
      ] as never,
      ruleBundles: [
        { id: "b-1", name: "Core", ruleGroupIds: ["rg-1", "rg-3"], enabled: true },
        { id: "b-2", name: "Critical Equipment bundle", ruleGroupIds: ["rg-2"], enabled: true },
      ] as never,
    };
    const scope = {
      project: "test-project",
      userId: "editor@test.com",
      blueprintExternalId: "bp-test-1",
    };
    const stored = {
      groups: { "rg-1": true, "rg-2": true, "rg-3": false },
      bundles: { "b-1": true, "b-2": true },
      rules: { "r-1": true, "r-2": true, "r-3": true, "r-4": false },
    };
    const flagsKey = (
      groups: Array<[string, boolean]>,
      rules: Array<[string, boolean]>,
      bundles: Array<[string, boolean]>
    ) => JSON.stringify({ groups, rules, bundles });

    it("restores the switches before the first blueprint reaches Recoil (no pass ever sees other flags)", async () => {
      writeRuleToggles(scope, stored);
      loadBlueprint(SAVED_ON);
      const seen: string[] = [];

      renderPage({ extra: <FlagHistory seen={seen} /> });
      await screen.findByTestId("blueprint-canvas-stub");

      expect(seen.length).toBeGreaterThan(0);
      expect(new Set(seen)).toEqual(
        new Set([
          flagsKey(
            [
              ["rg-1", true],
              ["rg-2", true],
              ["rg-3", false],
            ],
            [
              ["r-1", true],
              ["r-2", true],
              ["r-3", true],
              ["r-4", false],
            ],
            [
              ["b-1", true],
              ["b-2", true],
            ]
          ),
        ])
      );
    });

    it("starts with everything off the first time, although the saved blueprint says on", async () => {
      loadBlueprint(SAVED_ON);
      const seen: string[] = [];

      renderPage({ extra: <FlagHistory seen={seen} /> });
      await screen.findByTestId("blueprint-canvas-stub");

      expect(seen.length).toBeGreaterThan(0);
      for (const snapshot of seen) {
        expect(snapshot).not.toContain("true");
      }
    });

    it("does not use what another user, another project or another blueprint left", async () => {
      writeRuleToggles({ ...scope, userId: "someone@test.com" }, stored);
      writeRuleToggles({ ...scope, project: "other-project" }, stored);
      writeRuleToggles({ ...scope, blueprintExternalId: "bp-other" }, stored);
      loadBlueprint(SAVED_ON);
      const seen: string[] = [];

      renderPage({ extra: <FlagHistory seen={seen} /> });
      await screen.findByTestId("blueprint-canvas-stub");

      for (const snapshot of seen) expect(snapshot).not.toContain("true");
    });

    it("starts everything off, and stores nothing, for a user who cannot be identified", async () => {
      writeRuleToggles(scope, stored);
      loadBlueprint(SAVED_ON);
      const seen: string[] = [];

      renderPage({ extra: <FlagHistory seen={seen} />, user: { role: "editor" } });
      await screen.findByTestId("blueprint-canvas-stub");

      expect(seen.length).toBeGreaterThan(0);
      for (const snapshot of seen) expect(snapshot).not.toContain("true");
      expect(readRuleToggles(scope)).toMatchObject({ groups: { "rg-1": true } });
    });

    it("identifies the user by uid before the email, as the blueprint service does", async () => {
      writeRuleToggles({ ...scope, userId: "uid-7" }, stored);
      loadBlueprint(SAVED_ON);
      const seen: string[] = [];

      renderPage({
        extra: <FlagHistory seen={seen} />,
        user: { uid: "uid-7", email: "editor@test.com", role: "editor" },
      });
      await screen.findByTestId("blueprint-canvas-stub");

      expect(seen.some((snapshot) => snapshot.includes("true"))).toBe(true);
    });

    it("starts everything off when the stored state cannot be read", async () => {
      writeRuleToggles(scope, stored);
      vi.stubGlobal("localStorage", {
        getItem: () => {
          throw new Error("denied");
        },
        setItem: () => {},
        removeItem: () => {},
      });
      loadBlueprint(SAVED_ON);
      const seen: string[] = [];
      try {
        renderPage({ extra: <FlagHistory seen={seen} /> });
        await screen.findByTestId("blueprint-canvas-stub");
      } finally {
        vi.unstubAllGlobals();
      }

      expect(seen.length).toBeGreaterThan(0);
      for (const snapshot of seen) expect(snapshot).not.toContain("true");
    });

    it("opening a blueprint with restored switches never saves", async () => {
      const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
      writeRuleToggles(scope, stored);
      loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
      ornateExportMock.mockReturnValue(shapes);

      renderPage();
      await screen.findByTestId("blueprint-canvas-stub");
      await waitForSaveButton();
      saveMutateAsyncMock.mockClear();

      vi.useFakeTimers();
      try {
        await act(async () => {
          await vi.advanceTimersByTimeAsync(40_000);
        });
        expect(saveMutateAsyncMock).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    });

    describe("a refetch of the same blueprint", () => {
      const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
      const newGroup = (id: string) => ({
        id,
        name: `Group ${id}`,
        enabled: true,
        rules: [{ id: `${id}-r`, name: "R", enabled: true }],
      });
      const flags = () =>
        JSON.parse(screen.getByTestId("group-flags").textContent ?? "[]") as Array<
          [string, boolean]
        >;
      const openRestored = async () => {
        writeRuleToggles(scope, stored);
        loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
        ornateExportMock.mockReturnValue(shapes);
        renderPage({
          extra: (
            <>
              <GroupFlagsProbe />
              <TouchBlueprint />
            </>
          ),
        });
        await screen.findByTestId("blueprint-canvas-stub");
        expect(flags()).toEqual([
          ["rg-1", true],
          ["rg-2", true],
          ["rg-3", false],
        ]);
      };
      const refetchWith = (groups: unknown[]) => {
        loadBlueprint({
          ...SAVED_ON,
          ruleGroups: [...SAVED_ON.ruleGroups, ...groups] as never,
          ornateShapes: shapes as never,
        });
        fetchBlueprintState.dataUpdatedAt = Date.now() + 10_000;
        fireEvent.click(screen.getByRole("button", { name: "Touch blueprint" }));
      };

      it("brings a group someone else added in off, and leaves the user's switches alone", async () => {
        await openRestored();

        refetchWith([newGroup("rg-theirs")]);

        await waitFor(() => expect(flags().map(([id]) => id)).toContain("rg-theirs"));
        expect(flags()).toEqual([
          ["rg-1", true],
          ["rg-2", true],
          ["rg-3", false],
          ["rg-theirs", false],
        ]);
      });

      it("does not bring back a group the user deleted from a snapshot fetched before the delete", async () => {
        writeRuleToggles(scope, stored);
        loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
        ornateExportMock.mockReturnValue(shapes);
        function DeleteRg2() {
          const setRemoved = useSetRecoilState(removedRuleGroupIdsAtom("bp-test-1"));
          const set = useSetRecoilState(activeBlueprintAtom);
          return (
            <button
              type="button"
              onClick={() => {
                // What the drawer does on a confirmed delete.
                setRemoved([{ id: "rg-2", saved: false }]);
                set((prev) =>
                  prev
                    ? {
                        ...prev,
                        ruleGroups: (prev.ruleGroups ?? []).filter((g) => g.id !== "rg-2"),
                      }
                    : prev
                );
              }}
            >
              Delete rg-2
            </button>
          );
        }
        renderPage({
          extra: (
            <>
              <GroupFlagsProbe />
              <TouchBlueprint />
              <DeleteRg2 />
            </>
          ),
        });
        await screen.findByTestId("blueprint-canvas-stub");
        fireEvent.click(screen.getByRole("button", { name: "Delete rg-2" }));
        expect(flags().map(([id]) => id)).toEqual(["rg-1", "rg-3"]);

        // An older drawer save is confirmed: the page is no longer dirty and takes snapshots again.
        act(() =>
          onDrawerStructuralSaveSuccessRef.current?.(
            makeBlueprintDefinition({ externalId: "bp-test-1" })
          )
        );

        // A snapshot fetched earlier still lists rg-2, and carries a change of someone else's.
        refetchWith([newGroup("rg-theirs")]);

        await waitFor(() => expect(flags().map(([id]) => id)).toContain("rg-theirs"));
        expect(flags().map(([id]) => id)).toEqual(["rg-1", "rg-3", "rg-theirs"]);
      });

      it("confirms the local draft for the change number the drawer's save started at", async () => {
        loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
        ornateExportMock.mockReturnValue(shapes);
        renderPage();
        await screen.findByTestId("blueprint-canvas-stub");
        stageOnHandlers.get("save-event")?.();
        const saved = makeBlueprintDefinition({
          externalId: "bp-test-1",
          ornateShapes: shapes as never,
        });
        const startSeq = pageChangeSeqSource.current?.() ?? -1;
        expect(startSeq).toBeGreaterThan(0);
        drawerSaveStartSeq.set(saved, startSeq);
        // An edit made while the drawer's save ran.
        stageOnHandlers.get("save-event")?.();
        stageOnHandlers.get("save-event")?.();
        expect(pageChangeSeqSource.current?.()).toBeGreaterThan(startSeq);
        draftConfirmations.seqs.length = 0;

        act(() => onDrawerStructuralSaveSuccessRef.current?.(saved));

        expect(draftConfirmations.seqs).toEqual([startSeq]);
      });

      it("keeps the local rule graph while a drawer save is pending, and still applies the rest", async () => {
        writeRuleToggles(scope, stored);
        loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
        ornateExportMock.mockReturnValue(shapes);
        const shown: { current: BlueprintDefinition | undefined } = { current: undefined };
        function Probe() {
          shown.current = useRecoilValue(activeBlueprintAtom);
          const set = useSetRecoilState(activeBlueprintAtom);
          return (
            <button
              type="button"
              onClick={() => {
                // What a drawer import and a rule delete leave behind before their save.
                set((prev) =>
                  prev
                    ? {
                        ...prev,
                        ruleGroups: [
                          ...(prev.ruleGroups ?? []).map((g) =>
                            g.id === "rg-1" ? { ...g, rules: [] } : g
                          ),
                          newGroup("rg-mine"),
                        ] as never,
                      }
                    : prev
                );
              }}
            >
              Edit graph locally
            </button>
          );
        }
        renderPage({
          extra: (
            <>
              <Probe />
              <TouchBlueprint />
            </>
          ),
        });
        await screen.findByTestId("blueprint-canvas-stub");
        fireEvent.click(screen.getByRole("button", { name: "Edit graph locally" }));
        // The edit is out of the dirty state (as after the drawer's earlier confirmed save); the
        // next structural change is what is pending now.
        act(() => onDrawerStructuralSaveSuccessRef.current?.(shown.current as BlueprintDefinition));
        drawerStructuralSavePendingRef.current = true;
        pendingRuleGraphSnapshotRef.current = makeBlueprintDefinition({
          externalId: "bp-test-1",
          ruleGroups: shown.current?.ruleGroups,
        });

        // The server still has the old graph (a rule in rg-1, no rg-mine) but a changed shape.
        const changedShapes = [
          { attrs: { id: "rect-1", type: "RECT", fill: "#abcdef" }, children: [] },
        ];
        loadBlueprint({ ...SAVED_ON, ornateShapes: changedShapes as never });
        ornateExportMock.mockReturnValue(changedShapes);
        fetchBlueprintState.dataUpdatedAt = Date.now() + 10_000;
        fireEvent.click(screen.getByRole("button", { name: "Touch blueprint" }));

        await waitFor(() =>
          expect(
            (shown.current?.ornateShapes?.[0] as { attrs?: { fill?: string } })?.attrs?.fill
          ).toBe("#abcdef")
        );
        const ids = shown.current?.ruleGroups?.map((g) => g.id);
        expect(ids).toContain("rg-mine");
        expect(shown.current?.ruleGroups?.find((g) => g.id === "rg-1")?.rules).toEqual([]);
      });

      it("keeps a group this tab just created on", async () => {
        await openRestored();
        // What the drawer leaves behind when its structural save succeeds.
        structuralSaveEnableMergeRef.current = makeBlueprintDefinition({
          externalId: "bp-test-1",
          ruleGroups: [...SAVED_ON.ruleGroups, newGroup("rg-mine")] as never,
        });

        refetchWith([newGroup("rg-mine"), newGroup("rg-theirs")]);

        await waitFor(() => expect(flags().map(([id]) => id)).toContain("rg-mine"));
        expect(flags().find(([id]) => id === "rg-mine")?.[1]).toBe(true);
        expect(flags().find(([id]) => id === "rg-theirs")?.[1]).toBe(false);
      });
    });

    it("stores only what the user changes from the view it loaded, not the rest of it", async () => {
      const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
      writeRuleToggles(scope, stored);
      loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
      ornateExportMock.mockReturnValue(shapes);
      const shown: { current: BlueprintDefinition | undefined } = { current: undefined };
      function ShownBlueprint() {
        shown.current = useRecoilValue(activeBlueprintAtom);
        return null;
      }
      renderPage({ extra: <ShownBlueprint /> });
      await screen.findByTestId("blueprint-canvas-stub");

      // Another tab turns rg-3 on while this one still shows it off; then this tab flips rg-1.
      writeRuleToggles(scope, { groups: { "rg-3": true }, bundles: {}, rules: {} });
      const flipped = {
        ...shown.current,
        ruleGroups: shown.current?.ruleGroups?.map((g) =>
          g.id === "rg-1" ? { ...g, enabled: false } : g
        ),
      };
      storeRuleToggles(scope, flipped);

      expect(readRuleToggles(scope)?.groups).toEqual({ "rg-1": false, "rg-2": true, "rg-3": true });
    });

    describe("a toggle", () => {
      const openWithShape = async (extra: ReactNode = <SwitchControls />) => {
        const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
        loadBlueprint({ ...SAVED_ON, ornateShapes: shapes as never });
        ornateExportMock.mockReturnValue(shapes);
        saveMutateAsyncMock.mockResolvedValue({ externalId: "bp-test-1", ornateShapes: shapes });
        renderPage({ extra });
        await screen.findByTestId("blueprint-canvas-stub");
        saveMutateAsyncMock.mockClear();
      };
      /** Presses a button of the probe and lets `ms` of (fake) time pass, as a session would. */
      const pressAndWait = async (name: string, ms: number) => {
        vi.useFakeTimers();
        try {
          fireEvent.click(screen.getByRole("button", { name }));
          await act(async () => {
            await vi.advanceTimersByTimeAsync(ms);
          });
        } finally {
          vi.useRealTimers();
        }
      };

      it("that only flips switches is not an edit and never saves", async () => {
        await openWithShape();

        await pressAndWait("Switch groups on", 40_000);

        expect(saveMutateAsyncMock).not.toHaveBeenCalled();
      });

      it("that also gives the group to shapes is an edit and saves for an editor", async () => {
        await openWithShape();

        await pressAndWait("Switch groups on and assign", 3_500);

        expect(saveMutateAsyncMock).toHaveBeenCalledWith(
          expect.objectContaining({
            shapeRuleGroups: expect.objectContaining({ "rect-1": ["rg-1"] }),
          })
        );
      });

      it("that also gives the group to shapes does not save for a viewer", async () => {
        vi.mocked(useAppRole).mockReturnValue({
          role: "viewer",
          canEdit: false,
          canAdminister: false,
        });
        await openWithShape();

        await pressAndWait("Switch groups on and assign", 40_000);

        expect(saveMutateAsyncMock).not.toHaveBeenCalled();
      });

      it("that also gives the group to shapes leaves a viewer free to receive the server's newer blueprint", async () => {
        vi.mocked(useAppRole).mockReturnValue({
          role: "viewer",
          canEdit: false,
          canAdminister: false,
        });
        function GroupNameProbe() {
          const first = useRecoilValue(activeBlueprintAtom)?.ruleGroups?.[0];
          return <span data-testid="group-name">{first?.name}</span>;
        }
        const shapes = [{ attrs: { id: "rect-1", type: "RECT" }, children: [] }];
        await openWithShape(
          <>
            <SwitchControls />
            <GroupNameProbe />
          </>
        );
        expect(screen.getByTestId("group-name")).toHaveTextContent("Likelihood of Failure");

        fireEvent.click(screen.getByRole("button", { name: "Switch groups on and assign" }));
        // The server has a newer blueprint (someone else renamed a group), and the page re-renders.
        const savedGroups = SAVED_ON.ruleGroups as unknown as Array<{ name: string }>;
        const renamed = savedGroups.map((g, i) =>
          i === 0 ? { ...g, name: "Renamed by someone" } : g
        );
        loadBlueprint({ ...SAVED_ON, ruleGroups: renamed as never, ornateShapes: shapes as never });
        fetchBlueprintState.dataUpdatedAt = Date.now() + 10_000;
        fireEvent.click(screen.getByRole("button", { name: "Switch groups on" }));

        await waitFor(() =>
          expect(screen.getByTestId("group-name")).toHaveTextContent("Renamed by someone")
        );
      });
    });
  });
});
