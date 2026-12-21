import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { BlueprintDMSService } from "@/Blueprint/service/blueprint-dms.service";
import { activeBlueprintAnnotationLabelsAtom, activeBlueprintAtom } from "@/Blueprint/state";
import { AppConfigContext } from "@/contexts/app-config-context";
import type { CogniteOrnate, OrnateFileAnnotation } from "@/ornate";
import { makeBlueprintDefinition, makeCanvasShape } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { defaultTestAppConfigValue } from "@/test-utils/renderWithProviders";
import type { FileInfo } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook } from "@testing-library/react";
import type Konva from "konva";
import type { MutableRefObject, ReactNode } from "react";
import { RecoilRoot, useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import useBlueprint, { MAX_BACKGROUND_FILES, PAGE_LIMIT_EXCEEDED_ERROR } from "./useBlueprint";

const mockExport = vi.fn((): import("@/ornate").OrnateShapeObject[] => [
  makeCanvasShape({ attrs: { id: "shape-1" } }),
]);
const mockAddShape = vi.fn();
const mockFindOne = vi.fn<(selector?: string) => unknown>(() => null);
const mockStageFind = vi.fn<(predicate: (node: Konva.Node) => boolean) => Konva.Node[]>(
  (predicate) => {
    return fileUrlInstances
      .filter((inst) => inst.shape.getLayer?.())
      .map((inst) => inst.shape as unknown as Konva.Node)
      .filter(predicate);
  }
);
const mockAdoptSystemNodes = vi.fn();
const mockDestroy = vi.fn();
const mockDraw = vi.fn();

const ornateViewerRef = {
  current: undefined,
} as MutableRefObject<CogniteOrnate | undefined>;

function setOrnateViewer(present: boolean) {
  if (!present) {
    ornateViewerRef.current = undefined;
    return;
  }
  ornateViewerRef.current = {
    export: mockExport,
    addShape: mockAddShape,
    zoomToID: vi.fn(),
    emitSaveEvent: vi.fn(),
    readOnly: false,
    history: {
      setAdapter: vi.fn(),
      commit: vi.fn(),
      refreshMeta: vi.fn(),
      barrier: vi.fn(),
      adoptSystemNodes: mockAdoptSystemNodes,
    },
    style: {},
    layers: {
      main: {
        findOne: mockFindOne,
        draw: mockDraw,
      },
    },
    stage: { findOne: mockFindOne, find: mockStageFind, fire: vi.fn() },
    moveTimeseriesLinkedDrawingShapesToTop: vi.fn(),
    moveOverlayToBandTop: vi.fn(),
    sortByZOrder: vi.fn(),
  } as unknown as CogniteOrnate;
}

// External SDK hook import; stubbed to inject a mock client without full auth providers.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: () => createMockCogniteClient({ project: "test-project" }),
}));

// Consumed via a direct hook import; stubbed to provide default app settings without AppConfigContext.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));

const { mockCalculatePosition } = vi.hoisted(() => ({
  mockCalculatePosition: vi.fn(() => ({ x: 50, y: 50 })),
}));

// Static geometry helper; stubbed to return deterministic coordinates for newly placed shapes.
vi.mock("@/Blueprint/utils/position-calculator", () => ({
  calculateNonOverlappingPosition: mockCalculatePosition,
}));

// Static canvas helper; stubbed to return deterministic annotation bounds without Konva layer math.
vi.mock("@/Blueprint/utils/annotation-canvas", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/utils/annotation-canvas")>();
  return {
    ...actual,
    diagramAnnotationPreviewBoundsOnMainLayer: vi.fn(() => ({
      x: 10,
      y: 20,
      width: 100,
      height: 80,
    })),
  };
});

// Static color utility; stubbed to return deterministic fill and opacity values.
vi.mock("@/ornate/utils/colors", () => ({
  getDefaultFillWithOpacity: vi.fn(() => "rgba(0, 0, 0, 0.4)"),
}));

// Collaborator is a static service; stubbed to avoid live DMS calls when saving global rule groups.
vi.mock("@/Blueprint/service/blueprint-dms.service", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/service/blueprint-dms.service")>();
  return {
    ...actual,
    default: {
      ...actual.default,
      saveGlobalRuleGroup: vi.fn(async () => undefined),
    },
  };
});

type FileUrlConfig = {
  id?: string;
  onLoadListeners?: Array<
    (shape: { shape: { id: () => string; getLayer: () => unknown } }) => void
  >;
  onErrorListeners?: Array<(shape: unknown, error: unknown) => void>;
  onAnnotationsLoad?: (annotations: OrnateFileAnnotation[], shapes: Konva.Rect[]) => void;
  onAnnotationClick?: (annotation: OrnateFileAnnotation, shape: Konva.Rect) => void;
};

type MockShape = {
  id?: () => string;
  getLayer?: () => unknown;
  setAttr?: (...args: unknown[]) => unknown;
  getAttr?: (...args: unknown[]) => unknown;
  destroy?: () => void;
  [key: string]: unknown;
};

const fileUrlInstances: Array<{
  config: FileUrlConfig;
  shape: MockShape;
}> = [];

// Canvas rendering library; FileURL stub avoids real PDF/image loading during hook tests.
vi.mock("@/ornate", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate")>();
  return {
    ...actual,
    FileURL: vi.fn(function MockFileURL(this: unknown, config: Record<string, unknown>) {
      const instance = {
        config,
        shape: {
          id: () => String(config.id ?? "file-shape"),
          setAttr: vi.fn(),
          getAttr: vi.fn(),
          destroy: mockDestroy,
          // On a layer until a test simulates the document being removed (undo).
          getLayer: vi.fn(() => ({})),
        },
      };
      fileUrlInstances.push(instance);
      return instance;
    }),
    Rect: vi.fn(function MockRect() {
      const attrs: Record<string, unknown> = {
        name: "drawing",
        fill: "transparent",
      };
      return {
        shape: {
          id: () => "annotation-rect",
          attrs,
          getAttr: vi.fn((key: string) => attrs[key]),
          setAttr: vi.fn((key: string, val: unknown) => {
            attrs[key] = val;
          }),
          moveToTop: vi.fn(),
          on: vi.fn(),
          getLayer: vi.fn(() => ({ batchDraw: vi.fn() })),
          cornerRadius: vi.fn(() => 0),
          width: vi.fn(() => 100),
          height: vi.fn(() => 80),
          hitFunc: vi.fn(),
        },
      };
    }),
    getFileFromCDF: vi.fn(() => vi.fn()),
    getAnnotationsFromCDF: vi.fn(() => vi.fn()),
  };
});

function renderUseBlueprint(options?: {
  isCanvasContentReady?: () => boolean;
  blueprint?: ReturnType<typeof makeBlueprintDefinition> | null;
}) {
  const blueprint =
    options && "blueprint" in options ? options.blueprint : makeBlueprintDefinition();
  const mockClient = createMockCogniteClient({ project: "test-project" });
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });

  function Wrapper({ children }: { children: ReactNode }) {
    return (
      <QueryClientProvider client={qc}>
        <RecoilRoot
          initializeState={({ set }) => {
            set(activeBlueprintAtom, blueprint ?? undefined);
            set(activeBlueprintAnnotationLabelsAtom, []);
          }}
        >
          <ServiceContext.Provider
            value={{
              client: mockClient,
              dmsService: BlueprintDMSService as typeof BlueprintDMSService,
            }}
          >
            <AppConfigContext.Provider value={{ ...defaultTestAppConfigValue }}>
              {children}
            </AppConfigContext.Provider>
          </ServiceContext.Provider>
        </RecoilRoot>
      </QueryClientProvider>
    );
  }

  return renderHook(
    () => {
      const hook = useBlueprint(ornateViewerRef, options);
      const blueprintState = useRecoilValue(activeBlueprintAtom);
      return { ...hook, blueprintState };
    },
    { wrapper: Wrapper }
  );
}

describe("useBlueprint", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockStageFind.mockReset().mockImplementation((predicate) => {
      return fileUrlInstances
        .filter((inst) => inst.shape.getLayer?.())
        .map((inst) => inst.shape as unknown as Konva.Node)
        .filter(predicate);
    });
    fileUrlInstances.length = 0;
    setOrnateViewer(true);
    mockExport.mockReturnValue([makeCanvasShape({ attrs: { id: "shape-1" } })]);
  });

  it("ignores the load of a document that was removed (undone) while it was loading", async () => {
    const zoomSpy = vi.fn();
    const saveSpy = vi.fn();
    ornateViewerRef.current!.zoomToID = zoomSpy;
    ornateViewerRef.current!.emitSaveEvent = saveSpy;
    const { result } = renderUseBlueprint({ isCanvasContentReady: () => true });
    const file = {
      externalId: "f-undone",
      id: 20,
      name: "Undone",
      mimeType: "application/pdf",
    } as FileInfo;
    await act(async () => result.current.addFile(file));
    mockAddShape.mockClear();
    const instance = fileUrlInstances[0]!;
    // Undo destroyed the group: it is no longer on a layer.
    (instance.shape.getLayer as ReturnType<typeof vi.fn>).mockReturnValue(null);

    instance.config.onLoadListeners?.[0]?.(
      instance as unknown as Parameters<NonNullable<FileUrlConfig["onLoadListeners"]>[0]>[0]
    );
    const annotation = {
      id: "ann-late",
      resourceType: "asset",
      metadata: { assetExternalId: "asset-late", page: 1 },
    } as OrnateFileAnnotation;
    const konvaShape = {
      getClientRect: () => ({ x: 0, y: 0, width: 50, height: 50 }),
    } as Konva.Rect;
    await act(async () => {
      instance.config.onAnnotationsLoad?.([annotation], [konvaShape]);
    });

    expect(zoomSpy).not.toHaveBeenCalled();
    expect(saveSpy).not.toHaveBeenCalled();
    expect(mockAddShape).not.toHaveBeenCalled();
  });

  it("removes failed file shape in onError listener and updates blueprint", async () => {
    const blueprint = makeBlueprintDefinition({ ornateShapes: [] });
    const { result } = renderUseBlueprint({
      isCanvasContentReady: () => true,
      blueprint,
    });
    const file = {
      externalId: "f-err",
      id: 3,
      name: "Err",
      mimeType: "application/pdf",
    } as FileInfo;
    await act(async () => result.current.addFile(file));
    const instance = fileUrlInstances[0]!;
    mockFindOne.mockReturnValue({ destroy: mockDestroy });
    mockExport.mockReturnValue([]);
    instance.config.onErrorListeners?.[0]?.(instance, new Error("load failed"));
    expect(mockDestroy).toHaveBeenCalled();
    expect(mockDraw).toHaveBeenCalled();
  });

  it("inherits parent rule groups when annotations load", async () => {
    const parentShapeId = "parent-file-shape";
    const blueprint = makeBlueprintDefinition({
      ornateShapes: [],
      ruleGroups: [{ id: "rg-parent", name: "Parent", rules: [], isGlobal: true }],
      shapeRuleGroups: { [parentShapeId]: ["rg-parent"] },
    });
    mockExport.mockReturnValue([
      makeCanvasShape({ attrs: { id: parentShapeId, type: "FILE_URL" } }),
    ]);
    const { result } = renderUseBlueprint({
      isCanvasContentReady: () => true,
      blueprint,
    });
    const file = {
      externalId: "f-ann",
      id: 4,
      name: "Ann",
      mimeType: "application/pdf",
    } as FileInfo;
    await act(async () => result.current.addFile(file));
    const instance = fileUrlInstances[0]!;
    const annotation = {
      id: "ann-load",
      resourceType: "asset",
      metadata: { assetExternalId: "asset-4", page: 1 },
    } as OrnateFileAnnotation;
    const konvaShape = {
      getClientRect: () => ({ x: 0, y: 0, width: 50, height: 50 }),
    } as Konva.Rect;
    await act(async () => {
      instance.config.onAnnotationsLoad?.([annotation], [konvaShape]);
    });
    expect(mockAddShape).toHaveBeenCalled();
  });

  it("adopts existing system nodes in a single batch when multiple annotations hit the skip path", async () => {
    const { result } = renderUseBlueprint({ isCanvasContentReady: () => true });
    const file = {
      externalId: "f-skip-batch",
      id: 99,
      name: "SkipBatchDoc",
      mimeType: "application/pdf",
    } as FileInfo;
    await act(async () => {
      await result.current.addFile(file);
    });

    const instance = fileUrlInstances[0]!;
    const parentFileId = instance.config.id!;

    const createMockNode = (id: string) => {
      const attrs: Record<string, unknown> = { id };
      return {
        id: () => id,
        attrs,
        getAttr: vi.fn((key: string) => attrs[key]),
        setAttr: vi.fn((key: string, val: unknown) => {
          attrs[key] = val;
        }),
      } as unknown as Konva.Node;
    };

    const existing1 = createMockNode(`ann-1-shape-${parentFileId}`);
    const existing2 = createMockNode(`ann-2-shape-${parentFileId}`);
    const existingNodes = [existing1, existing2];

    mockStageFind.mockImplementation((predicate: (node: Konva.Node) => boolean) =>
      existingNodes.filter(predicate)
    );

    const annotations: OrnateFileAnnotation[] = [
      {
        id: "ann-1",
        resourceType: "asset",
        metadata: { assetExternalId: "asset-1", page: 1 },
      } as OrnateFileAnnotation,
      {
        id: "ann-2",
        resourceType: "asset",
        metadata: { assetExternalId: "asset-2", page: 1 },
      } as OrnateFileAnnotation,
    ];

    mockAdoptSystemNodes.mockClear();
    mockAddShape.mockClear();

    await act(async () => {
      instance.config.onAnnotationsLoad?.(annotations, []);
    });

    expect(mockAdoptSystemNodes).toHaveBeenCalledTimes(1);
    expect(mockAdoptSystemNodes).toHaveBeenCalledWith([existing1, existing2]);
    expect(mockAddShape).not.toHaveBeenCalled();
  });

  it("returns PAGE_LIMIT_EXCEEDED when canvas already has MAX_BACKGROUND_FILES FILE_URL shapes", async () => {
    mockExport.mockReturnValue(
      Array.from({ length: MAX_BACKGROUND_FILES }, (_, i) =>
        makeCanvasShape({ attrs: { id: `file-${i}`, type: "FILE_URL" } })
      )
    );
    const { result } = renderUseBlueprint({ isCanvasContentReady: () => true });
    const file = {
      externalId: "f-limit",
      id: 99,
      name: "Too many",
      mimeType: "application/pdf",
    } as FileInfo;
    const outcome = await act(async () => result.current.addFile(file));
    expect(outcome.success).toBe(false);
    expect(outcome.error).toBe(PAGE_LIMIT_EXCEEDED_ERROR);
    expect(mockAddShape).not.toHaveBeenCalled();
  });
});
