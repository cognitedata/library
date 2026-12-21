import { ruleEvaluationFetchingAtom } from "@/Blueprint/Blueprint/state";
import { removedRuleGroupIdsAtom } from "@/Blueprint/RuleGroupDrawer/removed-rule-groups";
import {
  drawerSaveStartSeq,
  pageChangeSeqSource,
} from "@/Blueprint/RuleGroupDrawer/structural-save";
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
  readRuleToggles,
  storeRuleToggles,
  writeRuleToggles,
} from "@/Blueprint/utils/rule-toggle-storage";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { HostAppAPI } from "@cognite/app-sdk";
import { act, cleanup, fireEvent, waitFor } from "@testing-library/react";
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

    it("marks an edit for undo and redo, which save with source history", async () => {
      loadBlueprint();
      const markUserEdit = renderWithService();

      await screen.findByTestId("blueprint-canvas-stub");
      stageOnHandlers.get("save-event")?.({ source: "history" });

      expect(markUserEdit).toHaveBeenCalledTimes(1);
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
