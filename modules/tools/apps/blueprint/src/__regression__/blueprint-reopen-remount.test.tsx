/**
 * REGRESSION: reopening a blueprint (or a canvas remount while shapes load) left the blueprint
 * empty and/or saved by itself.
 *
 * 1. The blueprint canvas was replaced by a new one while the shapes were still loading into the
 *    first. The load finished into the destroyed canvas and was remembered as done, so the live
 *    canvas stayed empty and autosave kept skipping ("canvas export looks incomplete").
 * 2. Opening the same blueprint again (Home -> open) kept the previous visit's blueprint in
 *    state. Once the fresh copy was loaded, that older object looked like an edit and an unwanted
 *    save was triggered.
 *
 * LOCK: when the canvas is replaced mid-load the shapes are loaded again into the live canvas, and
 * only a real change of the blueprint (not a remount or effect re-run) marks it as edited.
 */

import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import BlueprintPage from "@/Blueprint/pages/BlueprintPage";
import { BlueprintProvider } from "@/Blueprint/providers/BlueprintContextProvider";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { HostAppAPI } from "@cognite/app-sdk";
import { act, cleanup } from "@testing-library/react";
import Konva from "konva";
import type { ReactElement, ReactNode } from "react";
import { StrictMode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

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
const stageOnHandlers = vi.hoisted(() => new Map<string, (...args: unknown[]) => void>());
const logWarnMock = vi.hoisted(() => vi.fn());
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

const allViewers = vi.hoisted(() => [] as Array<ReturnType<typeof createMockOrnateViewer>>);
const replaceViewerOnLoad = vi.hoisted(() => ({ enabled: false, done: false }));
const stubOnReadyRef = vi.hoisted(() => ({
  current: null as
    | ((viewer: { current: ReturnType<typeof createMockOrnateViewer> }) => void)
    | null,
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
        // The canvas is replaced by a new one while this load is still running.
        if (replaceViewerOnLoad.enabled && !replaceViewerOnLoad.done) {
          replaceViewerOnLoad.done = true;
          stubOnReadyRef.current?.({ current: createMockOrnateViewer() });
        }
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
        stageOnHandlers.set(event, handler);
      },
      off: vi.fn(),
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
  allViewers.push(viewer);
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
    }: {
      visible: boolean;
      onCancel?: () => void;
      onOk?: () => void;
      title?: string;
      children?: ReactNode;
      footer?: ReactElement | ReactElement[] | false | null;
    }) =>
      visible ? (
        <div data-testid="cogs-modal">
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
      stubOnReadyRef.current = onReady ?? null;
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
    trailingActions,
    isEditable,
    onTitleChange,
    startRenameRef,
    isExplicitSavePending,
    saveStatus,
  }: {
    title?: string;
    actions?: ReactNode;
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

const SHAPES = [
  { attrs: { id: "rect-1", type: "RECT", x: 0, y: 0, width: 10, height: 10 }, children: [] },
  { attrs: { id: "rect-2", type: "RECT", x: 20, y: 0, width: 10, height: 10 }, children: [] },
];

function PageHarness({ show }: { show: boolean }) {
  return show ? (
    <BlueprintProvider>
      <BlueprintPage />
    </BlueprintProvider>
  ) : null;
}

function importedShapeIds(viewer: (typeof allViewers)[number]): string[] {
  return viewer.import.mock.calls.flatMap(([shapes]) =>
    (shapes as Array<{ attrs: { id: string } }>).map((shape) => shape.attrs.id)
  );
}

describe("reopening a blueprint / remounting the canvas", () => {
  beforeEach(() => {
    vi.useRealTimers();
    vi.clearAllMocks();
    allViewers.length = 0;
    replaceViewerOnLoad.enabled = false;
    replaceViewerOnLoad.done = false;
    stubOnReadyRef.current = null;
    hostAppApiState.value = createFakeHostAppApi();
    blueprintStubControls.deferReady = false;
    blueprintStubControls.withCanvasShape = false;
    fileUrlHydrationPendingCount.value = 0;
    annotationFetcherBehavior.reject = false;
    stageOnHandlers.clear();
    sessionStorage.clear();
    navigationState.activeBlueprintId = "bp-test-1";
    commentsQueryState.isLoading = false;
    commentsQueryState.isError = false;
    commentsQueryState.data = new Map();
    saveMutationState.isPending = false;
    saveMutateAsyncMock.mockResolvedValue({ externalId: "bp-test-1", ornateShapes: SHAPES });
    ornateExportMock.mockReturnValue(SHAPES);
    vi.mocked(useAppRole).mockReturnValue({ role: "editor", canEdit: true, canAdminister: false });
    loadBlueprint({ ornateShapes: SHAPES as never });
  });

  afterEach(() => {
    vi.useRealTimers();
    cleanup();
  });

  function renderHarness(show: boolean, strict: boolean) {
    const ui = (visible: boolean) => {
      const page = <PageHarness show={visible} />;
      return strict ? <StrictMode>{page}</StrictMode> : page;
    };
    const result = renderWithProviders(ui(show), {
      mockClient: createMockCogniteClient({ project: "test-project" }),
      user: { email: "editor@test.com", role: "editor" },
      blueprintService: blueprintService(),
    });
    return { ...result, setShow: (visible: boolean) => result.rerender(ui(visible)) };
  }

  async function settle(ms: number) {
    // Two passes: work scheduled by a re-render that the first pass triggers still needs its timers.
    for (let pass = 0; pass < 2; pass++) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(pass === 0 ? ms : 100);
      });
    }
  }

  it("loads the shapes into the live canvas when the first canvas is replaced mid-load", async () => {
    replaceViewerOnLoad.enabled = true;
    vi.useFakeTimers();
    renderHarness(true, false);
    await settle(1_000);

    expect(allViewers.length).toBeGreaterThanOrEqual(2);
    const liveViewer = allViewers[allViewers.length - 1];
    expect(importedShapeIds(liveViewer)).toEqual(["rect-1", "rect-2"]);
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("loads the shapes into the live canvas under StrictMode remounts", async () => {
    replaceViewerOnLoad.enabled = true;
    vi.useFakeTimers();
    renderHarness(true, true);
    await settle(1_000);

    const liveViewer = allViewers[allViewers.length - 1];
    expect(importedShapeIds(liveViewer)).toEqual(expect.arrayContaining(["rect-1", "rect-2"]));
    await settle(35_000);
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });

  it("does not save by itself when the same blueprint is opened again", async () => {
    vi.useFakeTimers();
    const { setShow } = renderHarness(true, true);
    await settle(1_000);
    expect(allViewers.length).toBeGreaterThan(0);

    // Home, then open the same blueprint again: the previous visit's blueprint is still in state.
    setShow(false);
    await settle(1_000);
    // The reopened blueprint arrives as a fresh object (new last-opened time).
    loadBlueprint({ ornateShapes: SHAPES as never, lastOpened: Date.now() + 1 });
    setShow(true);
    await settle(1_000);
    expect(screen.getByTestId("blueprint-canvas-stub")).toBeInTheDocument();

    await settle(3_500);
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
    await settle(35_000);
    expect(saveMutateAsyncMock).not.toHaveBeenCalled();
  });
});
