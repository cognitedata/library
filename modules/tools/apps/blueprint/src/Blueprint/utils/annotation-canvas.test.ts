import { RULE_EVAL_STAGE_HYDRATED_EVENT } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { CogniteOrnate, OrnateFileAnnotation } from "@/ornate";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import Konva from "konva";
import { afterEach, describe, expect, it, vi } from "vitest";

import { getDefaultFillWithOpacity } from "@/ornate/utils/colors";
import {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
  ANNOTATION_HOVER_FILL,
  DIAGRAM_ANNOTATION_ID_PLACEHOLDER,
  addAnnotationShapesInChunks,
  addAnnotationShapesTracked,
  allocateDiagramLinkedShapeId,
  annotationHasDrawableLink,
  annotationPassesFilters,
  annotationStrokeStyle,
  applyDiagramAnnotationSuppressionsOnStage,
  canonicalDiagramAnnotationId,
  configureDefaultDiagramAnnotationMarker,
  diagramAnnotationPreviewBoundsOnMainLayer,
  extractDiagramAnnotationIdFromShapeKey,
  getSuppressedDiagramAnnotationIdsForFile,
  isDefaultAnnotationMarkerFill,
  isDefaultDiagramAnnotationMarker,
  isDiagramAnnotationSuppressed,
  isDiagramAssetAnnotationDrawing,
  isLegacyYellowAnnotationFill,
  mergeSuppressedDiagramAnnotationIdsIntoExport,
  migrateLegacyAnnotationDefaultStyles,
  placeDiagramAnnotationRect,
  restyleLegacyAnnotationMarkerIfNeeded,
  restyleLegacyDiagramAnnotationMarkersOnStage,
  setDiagramAnnotationSelection,
  stampAnnotationLinkAttrs,
  suppressDiagramAnnotationsInExport,
} from "./annotation-canvas";

function annotation(overrides: Partial<OrnateFileAnnotation> = {}): OrnateFileAnnotation {
  return {
    id: "ann-1",
    resourceType: "asset",
    metadata: { assetExternalId: "asset-1", assetSpace: "sp", text: "Pump" },
    ...overrides,
  } as OrnateFileAnnotation;
}

describe("annotationPassesFilters", () => {
  it("accepts approved asset annotations and rejects rejected/unknown", () => {
    expect(annotationPassesFilters(annotation())).toBe(true);
    expect(annotationPassesFilters(annotation({ metadata: { status: "rejected" } }))).toBe(false);
    expect(annotationPassesFilters(annotation({ resourceType: "unknown" }))).toBe(false);
    expect(
      annotationPassesFilters(annotation({ metadata: { assetExternalId: undefined } as never }))
    ).toBe(false);
  });
});

describe("stampAnnotationLinkAttrs", () => {
  it("stamps asset, timeseries, and file attrs on rect nodes", () => {
    const rect = new Konva.Rect();
    stampAnnotationLinkAttrs(
      rect,
      annotation({
        resourceType: "timeseries",
        metadata: {
          timeseriesExternalId: "ts-1",
          timeseriesSpace: "sp_ts",
          text: "Pressure",
        },
      })
    );
    expect(rect.getAttr("coreTimeseriesExternalId")).toBe("ts-1");
    expect(rect.getAttr("coreTimeseriesName")).toBe("Pressure");

    const fileRect = new Konva.Rect();
    stampAnnotationLinkAttrs(
      fileRect,
      annotation({
        resourceType: "file",
        metadata: { fileExternalId: "file-1", fileSpace: "sp_file" },
      })
    );
    expect(fileRect.getAttr("coreFileExternalId")).toBe("file-1");
  });
});

describe("allocateDiagramLinkedShapeId", () => {
  it("returns canonical id when stage is missing", () => {
    expect(allocateDiagramLinkedShapeId(undefined, "ann-1", "file-1")).toEqual({
      shapeId: "ann-1-shape",
      skip: false,
    });
  });

  it("skips when canonical or legacy shape already exists", () => {
    const stage = {
      find: vi.fn((fn: (node: Konva.Node) => boolean) => {
        const node = { id: () => "ann-1-shape-file-1", attrs: { id: "ann-1-shape-file-1" } };
        return fn(node as never) ? [node] : [];
      }),
    } as unknown as Konva.Stage;
    expect(allocateDiagramLinkedShapeId(stage, "ann-1", "file-1")).toEqual({
      shapeId: "ann-1-shape-file-1",
      skip: true,
    });
  });
});

describe("annotationStrokeStyle and drawable link", () => {
  it("returns stroke styles by resource type", () => {
    expect(annotationStrokeStyle(annotation({ resourceType: "timeseries" }))).toEqual({
      stroke: "#0066CC",
    });
    expect(annotationStrokeStyle(annotation({ resourceType: "file" }))).toEqual({
      stroke: "#9900CC",
      dash: [4, 4],
    });
    expect(annotationStrokeStyle(annotation())).toEqual({ stroke: ANNOTATION_DEFAULT_STROKE });
    expect(annotationHasDrawableLink(annotation())).toBe(true);
    expect(annotationHasDrawableLink(annotation({ resourceType: "timeseries" }))).toBe(false);
  });
});

describe("legacy annotation marker restyle", () => {
  it("detects legacy yellow default fill across serializations", () => {
    expect(isLegacyYellowAnnotationFill(getDefaultFillWithOpacity())).toBe(true);
    expect(isLegacyYellowAnnotationFill("rgba(247, 196, 49, 0.4)")).toBe(true);
    expect(isLegacyYellowAnnotationFill("rgb(247, 196, 49)")).toBe(true);
    expect(isLegacyYellowAnnotationFill("#F7C431")).toBe(true);
    expect(isLegacyYellowAnnotationFill(ANNOTATION_DEFAULT_FILL)).toBe(false);
    expect(isLegacyYellowAnnotationFill("rgba(255, 0, 0, 0.5)")).toBe(false);
    expect(isLegacyYellowAnnotationFill("#ffdd00")).toBe(false);
  });

  it("identifies diagram asset annotation drawings", () => {
    const assetDrawing = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
    });
    const tsDrawing = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      coreTimeseriesExternalId: "ts-1",
    });
    const plainDrawing = new Konva.Rect({ name: "drawing" });
    expect(isDiagramAssetAnnotationDrawing(assetDrawing)).toBe(true);
    expect(isDiagramAssetAnnotationDrawing(tsDrawing)).toBe(false);
    expect(isDiagramAssetAnnotationDrawing(plainDrawing)).toBe(false);
  });

  it("restyles legacy yellow markers to magenta CDF outline", () => {
    const shape = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: getDefaultFillWithOpacity(),
      stroke: "transparent",
      strokeWidth: 2,
    });
    restyleLegacyAnnotationMarkerIfNeeded(shape, annotation());
    expect(shape.fill()).toBe(ANNOTATION_DEFAULT_FILL);
    expect(shape.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
    expect(shape.strokeWidth()).toBe(ANNOTATION_DEFAULT_STROKE_WIDTH);
    expect(shape.cornerRadius()).toBe(ANNOTATION_DEFAULT_CORNER_RADIUS);
    expect(shape.getAttr("strokeScaleEnabled")).toBe(false);
    expect((shape.attrs._originalAttrs as { fill?: string }).fill).toBe(ANNOTATION_DEFAULT_FILL);
    expect((shape.attrs._originalAttrs as { stroke?: string }).stroke).toBe(
      ANNOTATION_DEFAULT_STROKE
    );
    expect((shape.attrs._originalAttrs as { cornerRadius?: number }).cornerRadius).toBe(
      ANNOTATION_DEFAULT_CORNER_RADIUS
    );
  });

  it("restyles blue thick square markers to magenta CDF outline", () => {
    const shape = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: ANNOTATION_DEFAULT_FILL,
      stroke: "rgba(74, 103, 251, 0.75)",
      strokeWidth: 2,
      cornerRadius: 0,
    });
    restyleLegacyAnnotationMarkerIfNeeded(shape, annotation());
    expect(shape.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
    expect(shape.strokeWidth()).toBe(ANNOTATION_DEFAULT_STROKE_WIDTH);
    expect(shape.cornerRadius()).toBe(ANNOTATION_DEFAULT_CORNER_RADIUS);
  });

  it("restyles persisted markers on stage", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 200,
      height: 200,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const yellowAnnotation = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: "rgb(247, 196, 49)",
      stroke: "transparent",
      strokeWidth: 2,
    });
    const redAnnotation = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-2",
      fill: "rgba(255, 0, 0, 0.5)",
      stroke: "transparent",
      strokeWidth: 2,
    });
    const yellowFreehand = new Konva.Rect({
      name: "drawing",
      fill: "rgb(247, 196, 49)",
      stroke: "transparent",
      strokeWidth: 2,
    });
    const blueAnnotation = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-3",
      fill: ANNOTATION_DEFAULT_FILL,
      stroke: "rgba(74, 103, 251, 0.75)",
      strokeWidth: 2,
      cornerRadius: 0,
    });
    layer.add(yellowAnnotation, redAnnotation, yellowFreehand, blueAnnotation);
    expect(restyleLegacyDiagramAnnotationMarkersOnStage(stage)).toBe(2);
    expect(yellowAnnotation.fill()).toBe(ANNOTATION_DEFAULT_FILL);
    expect(yellowAnnotation.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
    expect(yellowAnnotation.strokeWidth()).toBe(ANNOTATION_DEFAULT_STROKE_WIDTH);
    expect(yellowAnnotation.cornerRadius()).toBe(ANNOTATION_DEFAULT_CORNER_RADIUS);
    expect(redAnnotation.fill()).toBe("rgba(255, 0, 0, 0.5)");
    expect(redAnnotation.stroke()).not.toBe(ANNOTATION_DEFAULT_STROKE);
    expect(blueAnnotation.stroke()).toBe(ANNOTATION_DEFAULT_STROKE);
    expect(yellowFreehand.fill()).toBe("rgb(247, 196, 49)");
    stage.destroy();
  });

  it("migrates yellow default style map entries", () => {
    const migrated = migrateLegacyAnnotationDefaultStyles({
      "ann-1": { fill: "rgb(247, 196, 49)", stroke: "transparent" },
      "rect-1": { fill: "rgba(255, 0, 0, 0.5)", stroke: "#000" },
    });
    expect(migrated?.["ann-1"]).toEqual({
      fill: ANNOTATION_DEFAULT_FILL,
      stroke: ANNOTATION_DEFAULT_STROKE,
    });
    expect(migrated?.["rect-1"]).toEqual({
      fill: "rgba(255, 0, 0, 0.5)",
      stroke: "#000",
    });
  });

  it("does not restyle rule-painted markers", () => {
    const shape = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: "rgba(255, 0, 0, 0.5)",
      stroke: "transparent",
      strokeWidth: 2,
    });
    restyleLegacyAnnotationMarkerIfNeeded(shape, annotation());
    expect(shape.fill()).toBe("rgba(255, 0, 0, 0.5)");
    expect(shape.stroke()).toBe("transparent");
    expect(shape.getAttr("strokeScaleEnabled")).not.toBe(false);
  });
});

describe("default diagram annotation marker gate and configure", () => {
  it("isDefaultAnnotationMarkerFill accepts transparent and hover wash", () => {
    expect(isDefaultAnnotationMarkerFill(ANNOTATION_DEFAULT_FILL)).toBe(true);
    expect(isDefaultAnnotationMarkerFill(ANNOTATION_HOVER_FILL)).toBe(true);
    expect(isDefaultAnnotationMarkerFill("rgba(255, 0, 0, 0.5)")).toBe(false);
  });

  it("isDefaultDiagramAnnotationMarker gates asset annotations with default fill only", () => {
    const defaultMarker = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: ANNOTATION_DEFAULT_FILL,
    });
    const rulePainted = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-2",
      fill: "rgba(255, 0, 0, 0.5)",
    });
    expect(isDefaultDiagramAnnotationMarker(defaultMarker)).toBe(true);
    expect(isDefaultDiagramAnnotationMarker(rulePainted)).toBe(false);
  });

  it("configureDefaultDiagramAnnotationMarker sets strokeScaleEnabled, hitFunc, and constant corner radius", () => {
    const shape = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: ANNOTATION_DEFAULT_FILL,
      width: 40,
      height: 30,
    });
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 200,
      height: 200,
    });
    expect(configureDefaultDiagramAnnotationMarker(shape, stage, annotation())).toBe(true);
    expect(shape.getAttr("strokeScaleEnabled")).toBe(false);
    expect(shape.cornerRadius()).toBe(ANNOTATION_DEFAULT_CORNER_RADIUS);
    expect(shape.hitFunc()).toBeTypeOf("function");
    stage.destroy();
  });

  it("setDiagramAnnotationSelection persists hover wash while selected", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 200,
      height: 200,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const marker = new Konva.Rect({
      id: "ann-marker",
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: ANNOTATION_DEFAULT_FILL,
      width: 40,
      height: 30,
    });
    const rulePainted = new Konva.Rect({
      id: "ann-rule",
      name: "drawing",
      coreAssetExternalId: "asset-2",
      fill: "rgba(255, 0, 0, 0.5)",
      width: 40,
      height: 30,
    });
    layer.add(marker, rulePainted);
    configureDefaultDiagramAnnotationMarker(marker, stage, annotation());

    setDiagramAnnotationSelection(stage, [marker]);
    expect(marker.fill()).toBe(ANNOTATION_HOVER_FILL);
    marker.fire("mouseleave");
    expect(marker.fill()).toBe(ANNOTATION_HOVER_FILL);

    setDiagramAnnotationSelection(stage, []);
    expect(marker.fill()).toBe(ANNOTATION_DEFAULT_FILL);
    expect(rulePainted.fill()).toBe("rgba(255, 0, 0, 0.5)");
    stage.destroy();
  });

  it("hover handlers apply transparent magenta fill on default markers only", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 200,
      height: 200,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const marker = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-1",
      fill: ANNOTATION_DEFAULT_FILL,
      width: 40,
      height: 30,
    });
    const rulePainted = new Konva.Rect({
      name: "drawing",
      coreAssetExternalId: "asset-2",
      fill: "rgba(255, 0, 0, 0.5)",
      width: 40,
      height: 30,
    });
    layer.add(marker, rulePainted);
    configureDefaultDiagramAnnotationMarker(marker, stage, annotation());
    configureDefaultDiagramAnnotationMarker(rulePainted, stage, annotation());

    marker.fire("mouseenter");
    expect(marker.fill()).toBe(ANNOTATION_HOVER_FILL);
    marker.fire("mouseleave");
    expect(marker.fill()).toBe(ANNOTATION_DEFAULT_FILL);

    rulePainted.fire("mouseenter");
    expect(rulePainted.fill()).toBe("rgba(255, 0, 0, 0.5)");
    stage.destroy();
  });
});

describe("diagram annotation id helpers", () => {
  it("canonicalizes placeholder and parent-prefixed ids", () => {
    expect(canonicalDiagramAnnotationId(`${DIAGRAM_ANNOTATION_ID_PLACEHOLDER}-ann-x`)).toBe(
      "ann-x"
    );
    expect(canonicalDiagramAnnotationId("file-1-ann-y", "file-1")).toBe("ann-y");
    expect(canonicalDiagramAnnotationId("", "file-1")).toBe("");
    expect(isDiagramAnnotationSuppressed(new Set(["ann-z"]), "file-1-ann-z", "file-1")).toBe(true);
    expect(isDiagramAnnotationSuppressed(new Set(["other"]), "ann-1", "file-1")).toBe(false);
  });

  it("extracts annotation id from shape keys", () => {
    expect(extractDiagramAnnotationIdFromShapeKey("ann-1-shape-file-1", "file-1")).toBe("ann-1");
    expect(extractDiagramAnnotationIdFromShapeKey("file-1-ann-2-shape-file-1", "file-1")).toBe(
      "ann-2"
    );
    expect(extractDiagramAnnotationIdFromShapeKey("ann-3-shape")).toBe("ann-3");
  });
});

describe("suppression merge and export", () => {
  const fileShape: OrnateShapeObject = {
    className: "Group",
    attrs: {
      id: "file-1",
      type: "FILE_URL",
      suppressedDiagramAnnotationIds: ["ann-a"],
    },
    children: [],
  };

  it("merges suppressed ids from prior exports", () => {
    const exported: OrnateShapeObject[] = [
      { className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] },
    ];
    const merged = mergeSuppressedDiagramAnnotationIdsIntoExport(exported, [fileShape]);
    expect(merged[0]?.attrs?.suppressedDiagramAnnotationIds).toEqual(["ann-a"]);
  });

  it("returns exported shapes unchanged when no suppressions to merge", () => {
    const exported: OrnateShapeObject[] = [
      { className: "Group", attrs: { id: "file-2", type: "FILE_URL" }, children: [] },
    ];
    expect(mergeSuppressedDiagramAnnotationIdsIntoExport(exported, [])).toBe(exported);
  });

  it("suppresses annotations in export tree", () => {
    const shapes: OrnateShapeObject[] = [
      {
        className: "Group",
        attrs: { id: "file-1", type: "FILE_URL" },
        children: [],
      },
    ];
    const next = suppressDiagramAnnotationsInExport(shapes, [
      { parentFileId: "file-1", annotationId: "ann-b" },
    ]);
    expect(next[0]?.attrs?.suppressedDiagramAnnotationIds).toEqual(["ann-b"]);
  });

  it("reads suppressed ids from blueprint and stage", () => {
    const blueprint = {
      ornateShapes: [fileShape],
    } as unknown as BlueprintDefinition;
    const fromBlueprint = getSuppressedDiagramAnnotationIdsForFile(blueprint, "file-1");
    expect(fromBlueprint.has("ann-a")).toBe(true);

    const fileNode = new Konva.Group({ id: "file-1" });
    fileNode.setAttr("suppressedDiagramAnnotationIds", ["ann-live"]);
    const stage = {
      find: (fn: (node: Konva.Node) => boolean) => (fn(fileNode) ? [fileNode] : []),
    } as unknown as Konva.Stage;
    const merged = getSuppressedDiagramAnnotationIdsForFile(blueprint, "file-1", stage);
    expect(merged.has("ann-live")).toBe(true);
  });

  it("returns empty set when blueprint has no matching file shape", () => {
    expect(getSuppressedDiagramAnnotationIdsForFile(undefined, "missing")).toEqual(new Set());
  });

  it("stamps suppressions onto live FILE_URL nodes", () => {
    const fileNode = new Konva.Group({ id: "file-1" });
    const stage = {
      find: (fn: (node: Konva.Node) => boolean) => (fn(fileNode) ? [fileNode] : []),
    } as unknown as Konva.Stage;
    applyDiagramAnnotationSuppressionsOnStage(stage, [
      { parentFileId: "file-1", annotationId: "ann-c" },
    ]);
    expect(fileNode.getAttr("suppressedDiagramAnnotationIds")).toEqual(["ann-c"]);
  });
});

describe("diagramAnnotationPreviewBoundsOnMainLayer", () => {
  it("uses client rect when main layer is provided", () => {
    const shape = new Konva.Rect({ x: 10, y: 20, width: 30, height: 40 });
    const mainLayer = new Konva.Group() as unknown as Konva.Layer;
    vi.spyOn(shape, "getClientRect").mockReturnValue({ x: 5, y: 6, width: 7, height: 8 } as never);
    expect(diagramAnnotationPreviewBoundsOnMainLayer(shape, mainLayer)).toEqual({
      x: 5,
      y: 6,
      width: 7,
      height: 8,
    });
  });

  it("falls back to parent-relative bounds without main layer", () => {
    const parent = new Konva.Group({ x: 100, y: 50 });
    const shape = new Konva.Rect({ x: 10, y: 20, width: 30, height: 40 });
    parent.add(shape);
    expect(diagramAnnotationPreviewBoundsOnMainLayer(shape, undefined)).toEqual({
      x: 110,
      y: 70,
      width: 30,
      height: 40,
    });
  });
});

describe("allocateDiagramLinkedShapeId edge cases", () => {
  it("skips when primary node matches parent file on stage", () => {
    const primaryNode = new Konva.Rect({ id: "ann-1-shape" });
    primaryNode.setAttr("parentFileId", "file-1");
    const stage = {
      find: (fn: (node: Konva.Node) => boolean) => (fn(primaryNode) ? [primaryNode] : []),
    } as unknown as Konva.Stage;
    expect(allocateDiagramLinkedShapeId(stage, "ann-1", "file-1")).toEqual({
      shapeId: "ann-1-shape",
      skip: true,
    });
  });

  it("stamps parentFileId on legacy page-1 primary node", () => {
    const primaryNode = new Konva.Rect({ id: "ann-2-shape" });
    primaryNode.setAttr("pageNumber", 1);
    const stage = {
      find: (fn: (node: Konva.Node) => boolean) => (fn(primaryNode) ? [primaryNode] : []),
    } as unknown as Konva.Stage;
    expect(allocateDiagramLinkedShapeId(stage, "ann-2", "file-2", 1)).toEqual({
      shapeId: "ann-2-shape",
      skip: true,
    });
    expect(primaryNode.getAttr("parentFileId")).toBe("file-2");
  });

  it("skips primary id collision when parent file is absent", () => {
    const primaryNode = new Konva.Rect({ id: "ann-3-shape" });
    const stage = {
      find: (fn: (node: Konva.Node) => boolean) => (fn(primaryNode) ? [primaryNode] : []),
    } as unknown as Konva.Stage;
    expect(allocateDiagramLinkedShapeId(stage, "ann-3", undefined)).toEqual({
      shapeId: "ann-3-shape",
      skip: true,
    });
  });

  it("accepts suggested asset annotations", () => {
    expect(
      annotationPassesFilters(
        annotation({ metadata: { status: "suggested", assetExternalId: "asset-1" } })
      )
    ).toBe(true);
  });

  it("stampAnnotationLinkAttrs no-ops without metadata", () => {
    const rect = new Konva.Rect();
    stampAnnotationLinkAttrs(rect, annotation({ metadata: undefined }));
    expect(rect.getAttr("coreAssetExternalId")).toBeUndefined();
  });

  it("suppressDiagramAnnotationsInExport returns input when suppressions empty", () => {
    const shapes: OrnateShapeObject[] = [
      { className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] },
    ];
    expect(suppressDiagramAnnotationsInExport(shapes, [])).toBe(shapes);
    expect(
      suppressDiagramAnnotationsInExport(undefined, [{ parentFileId: "f", annotationId: "a" }])
    ).toEqual([]);
  });

  describe("placeDiagramAnnotationRect", () => {
    it("places a rect on its preview bounds after the sheet group is moved and scaled", () => {
      const stage = new Konva.Stage({
        container: document.createElement("div"),
        width: 1000,
        height: 1000,
      });
      const mainLayer = new Konva.Layer();
      stage.add(mainLayer);

      const sheet = new Konva.Group({ id: "sheet-1", x: 100, y: 150, scaleX: 2, scaleY: 2 });
      mainLayer.add(sheet);

      const preview = new Konva.Rect({ x: 20, y: 30, width: 40, height: 50 });
      sheet.add(preview);

      const rect = new Konva.Rect({ id: "rect-1", x: 0, y: 0, width: 10, height: 10 });
      mainLayer.add(rect);

      placeDiagramAnnotationRect(rect, preview, mainLayer);

      expect(rect.x()).toBe(100 + 20 * 2);
      expect(rect.y()).toBe(150 + 30 * 2);
      expect(rect.width()).toBe(40 * 2);
      expect(rect.height()).toBe(50 * 2);
    });
  });
});

describe("addAnnotationShapesInChunks", () => {
  const createMockViewer = (options?: {
    stage?: Konva.Stage;
    mainLayer?: Konva.Layer;
    addShape?: (shapes: unknown) => void;
    isGestureActive?: () => boolean;
  }) => {
    const stage =
      options?.stage ??
      new Konva.Stage({
        container: document.createElement("div"),
        width: 1000,
        height: 1000,
      });
    const mainLayer = options?.mainLayer ?? new Konva.Layer();
    if (!mainLayer.getStage()) {
      stage.add(mainLayer);
    }

    const viewer = {
      stage,
      layers: { main: mainLayer },
      isGestureActive: options?.isGestureActive ?? vi.fn(() => false),
      addShape: options?.addShape ?? vi.fn(),
      moveOverlayToBandTop: vi.fn(),
      history: {
        adoptSystemNodes: vi.fn(),
        scheduleRebase: vi.fn(),
      },
      moveTimeseriesLinkedDrawingShapesToTop: vi.fn(),
    } as unknown as CogniteOrnate;

    return { viewer, stage, mainLayer };
  };

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("leaves rect bounds unchanged when preview has been removed or is not on a layer", () => {
    const { viewer, stage, mainLayer } = createMockViewer();
    const sheet = new Konva.Group({ id: "sheet-1", x: 100, y: 150 });
    mainLayer.add(sheet);

    // Attached preview
    const attachedPreview = new Konva.Rect({ x: 20, y: 30, width: 40, height: 50 });
    sheet.add(attachedPreview);
    const rectWithAttachedPreview = new Rect({
      id: "rect-attached",
      x: 0,
      y: 0,
      width: 10,
      height: 10,
      parentFileId: "sheet-1",
    });

    // Removed preview
    const removedPreview = new Konva.Rect({ x: 200, y: 300, width: 40, height: 50 });
    sheet.add(removedPreview);
    removedPreview.remove();
    const rectWithRemovedPreview = new Rect({
      id: "rect-removed",
      x: 55,
      y: 65,
      width: 75,
      height: 85,
      parentFileId: "sheet-1",
    });

    // Detached preview (never added to layer)
    const detachedPreview = new Konva.Rect({ x: 500, y: 600, width: 40, height: 50 });
    const rectWithDetachedPreview = new Rect({
      id: "rect-detached",
      x: 12,
      y: 34,
      width: 56,
      height: 78,
      parentFileId: "sheet-1",
    });

    addAnnotationShapesInChunks(
      viewer,
      [rectWithAttachedPreview, rectWithRemovedPreview, rectWithDetachedPreview],
      [attachedPreview, removedPreview, detachedPreview],
      "sheet-1"
    );

    // Attached preview placed rect based on preview bounds
    expect(rectWithAttachedPreview.shape.x()).toBe(120);
    expect(rectWithAttachedPreview.shape.y()).toBe(180);
    expect(rectWithAttachedPreview.shape.width()).toBe(40);
    expect(rectWithAttachedPreview.shape.height()).toBe(50);

    // Removed and detached previews left original rect bounds untouched
    expect(rectWithRemovedPreview.shape.x()).toBe(55);
    expect(rectWithRemovedPreview.shape.y()).toBe(65);
    expect(rectWithRemovedPreview.shape.width()).toBe(75);
    expect(rectWithRemovedPreview.shape.height()).toBe(85);

    expect(rectWithDetachedPreview.shape.x()).toBe(12);
    expect(rectWithDetachedPreview.shape.y()).toBe(34);
    expect(rectWithDetachedPreview.shape.width()).toBe(56);
    expect(rectWithDetachedPreview.shape.height()).toBe(78);

    stage.destroy();
  });

  it.each([
    {
      scenario: "document removed before first chunk",
      setup: () => {
        const { viewer, stage } = createMockViewer();
        const shape = new Rect({ id: "r-1", x: 0, y: 0, width: 10, height: 10 });
        const preview = new Konva.Rect({ id: "p-1", x: 10, y: 10, width: 20, height: 20 });
        return {
          viewer,
          shapes: [shape],
          previews: [preview],
          fileId: "doc-missing",
          chunkSize: undefined as number | undefined,
          stage,
          asyncAction: () => {},
        };
      },
    },
    {
      scenario: "document removed before a later chunk",
      setup: () => {
        const { viewer, stage, mainLayer } = createMockViewer();
        const doc = new Konva.Group({ id: "doc-to-remove" });
        mainLayer.add(doc);
        const shapes = [0, 1, 2, 3].map(
          (i) =>
            new Rect({
              id: `r-${i}`,
              x: 0,
              y: 0,
              width: 20,
              height: 20,
              parentFileId: "doc-to-remove",
            })
        );
        const previews = [0, 1, 2, 3].map((i) => {
          const p = new Konva.Rect({ id: `p-${i}`, x: 10, y: 10, width: 20, height: 20 });
          doc.add(p);
          return p;
        });
        return {
          viewer,
          shapes,
          previews,
          fileId: "doc-to-remove",
          chunkSize: 2,
          stage,
          asyncAction: () => {
            doc.remove();
            vi.runAllTimers();
          },
        };
      },
    },
    {
      scenario: "addShape throws synchronously",
      setup: () => {
        const { viewer, stage, mainLayer } = createMockViewer({
          addShape: vi.fn().mockImplementation(() => {
            throw new Error("addShape failed synchronously");
          }),
        });
        const doc = new Konva.Group({ id: "doc-throw" });
        mainLayer.add(doc);
        const shape = new Rect({
          id: "r-1",
          x: 0,
          y: 0,
          width: 10,
          height: 10,
          parentFileId: "doc-throw",
        });
        const preview = new Konva.Rect({ id: "p-1", x: 10, y: 10, width: 20, height: 20 });
        doc.add(preview);
        return {
          viewer,
          shapes: [shape],
          previews: [preview],
          fileId: "doc-throw",
          chunkSize: undefined as number | undefined,
          stage,
          asyncAction: () => {},
        };
      },
    },
    {
      scenario: "addShape throws in a later chunk",
      setup: () => {
        let callCount = 0;
        const { viewer, stage, mainLayer } = createMockViewer({
          addShape: vi.fn().mockImplementation(() => {
            callCount++;
            if (callCount === 2) throw new Error("addShape failed in later chunk");
          }),
        });
        const doc = new Konva.Group({ id: "doc-throw-later" });
        mainLayer.add(doc);
        const shapes = [
          new Rect({
            id: "r-1",
            x: 0,
            y: 0,
            width: 10,
            height: 10,
            parentFileId: "doc-throw-later",
          }),
          new Rect({
            id: "r-2",
            x: 0,
            y: 0,
            width: 10,
            height: 10,
            parentFileId: "doc-throw-later",
          }),
        ];
        const previews = [
          new Konva.Rect({ id: "p-1", x: 10, y: 10, width: 20, height: 20 }),
          new Konva.Rect({ id: "p-2", x: 10, y: 10, width: 20, height: 20 }),
        ];
        doc.add(previews[0], previews[1]);
        return {
          viewer,
          shapes,
          previews,
          fileId: "doc-throw-later",
          chunkSize: 1,
          stage,
          asyncAction: () => vi.runAllTimers(),
        };
      },
    },
    {
      scenario: "normal completion across multiple chunks",
      setup: () => {
        const { viewer, stage, mainLayer } = createMockViewer();
        const doc = new Konva.Group({ id: "doc-multi" });
        mainLayer.add(doc);
        const shapes = [0, 1, 2, 3, 4].map(
          (i) =>
            new Rect({ id: `r-${i}`, x: 0, y: 0, width: 20, height: 20, parentFileId: "doc-multi" })
        );
        const previews = [0, 1, 2, 3, 4].map((i) => {
          const p = new Konva.Rect({ id: `p-${i}`, x: 10, y: 10, width: 20, height: 20 });
          doc.add(p);
          return p;
        });
        return {
          viewer,
          shapes,
          previews,
          fileId: "doc-multi",
          chunkSize: 2,
          stage,
          asyncAction: () => vi.runAllTimers(),
        };
      },
    },
  ])("calls onComplete exactly once: $scenario", ({ setup }) => {
    vi.useFakeTimers();
    const consoleErrorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const { viewer, shapes, previews, fileId, chunkSize, stage, asyncAction } = setup();
      const onComplete = vi.fn();

      addAnnotationShapesInChunks(viewer, shapes, previews, fileId, onComplete, chunkSize);
      asyncAction();

      expect(onComplete).toHaveBeenCalledTimes(1);
      // Extra timer ticks should never trigger onComplete again
      vi.runAllTimers();
      expect(onComplete).toHaveBeenCalledTimes(1);

      stage.destroy();
    } finally {
      consoleErrorSpy.mockRestore();
      vi.useRealTimers();
    }
  });

  it("cancel stops queued chunk processing without calling onComplete", () => {
    vi.useFakeTimers();
    try {
      const { viewer, stage, mainLayer } = createMockViewer();
      const doc = new Konva.Group({ id: "doc-cancel" });
      mainLayer.add(doc);
      const shapes = [0, 1, 2, 3].map(
        (i) =>
          new Rect({ id: `r-${i}`, x: 0, y: 0, width: 20, height: 20, parentFileId: "doc-cancel" })
      );
      const previews = [0, 1, 2, 3].map((i) => {
        const p = new Konva.Rect({ id: `p-${i}`, x: 10, y: 10, width: 20, height: 20 });
        doc.add(p);
        return p;
      });
      const onComplete = vi.fn();
      const cancel = addAnnotationShapesInChunks(
        viewer,
        shapes,
        previews,
        "doc-cancel",
        onComplete,
        2
      );

      expect(viewer.addShape).toHaveBeenCalledTimes(1);
      expect(onComplete).not.toHaveBeenCalled();

      // Cancel before chunk 2 runs
      cancel();
      vi.runAllTimers();

      expect(viewer.addShape).toHaveBeenCalledTimes(1);
      expect(onComplete).not.toHaveBeenCalled();

      stage.destroy();
    } finally {
      vi.useRealTimers();
    }
  });

  /** A sheet document with `count` annotation previews and their rects. */
  const sheetWithBoxes = (mainLayer: Konva.Layer, docId: string, count: number) => {
    const doc = new Konva.Group({ id: docId });
    mainLayer.add(doc);
    const shapes = Array.from(
      { length: count },
      (_, i) =>
        new Rect({ id: `${docId}-r-${i}`, x: 0, y: 0, width: 20, height: 20, parentFileId: docId })
    );
    const previews = shapes.map((_, i) => {
      const p = new Konva.Rect({ id: `${docId}-p-${i}`, x: 10, y: 10, width: 20, height: 20 });
      doc.add(p);
      return p;
    });
    return { shapes, previews };
  };

  it("tracked: a sheet whose boxes fit in one chunk finishes loading and leaves nothing tracked", () => {
    const { viewer, stage, mainLayer } = createMockViewer();
    const { shapes, previews } = sheetWithBoxes(mainLayer, "doc-one-chunk", 3);
    const active = new Set<() => void>();
    const onComplete = vi.fn();

    expect(() =>
      addAnnotationShapesTracked(viewer, shapes, previews, "doc-one-chunk", active, onComplete)
    ).not.toThrow();

    expect(onComplete).toHaveBeenCalledTimes(1);
    expect(active.size).toBe(0);
    stage.destroy();
  });

  it("tracked: a removed sheet still finishes loading", () => {
    const { viewer, stage } = createMockViewer();
    const active = new Set<() => void>();
    const onComplete = vi.fn();
    addAnnotationShapesTracked(viewer, [], [], "doc-gone", active, onComplete);
    expect(onComplete).toHaveBeenCalledTimes(1);
    expect(active.size).toBe(0);
    stage.destroy();
  });

  it("tracked: keeps the cancel while chunks are queued and drops it when they finish", () => {
    vi.useFakeTimers();
    try {
      const { viewer, stage, mainLayer } = createMockViewer();
      const { shapes, previews } = sheetWithBoxes(mainLayer, "doc-many", 400);
      const active = new Set<() => void>();
      const onComplete = vi.fn();
      addAnnotationShapesTracked(viewer, shapes, previews, "doc-many", active, onComplete);

      expect(active.size).toBe(1);
      expect(onComplete).not.toHaveBeenCalled();
      vi.runAllTimers();
      expect(onComplete).toHaveBeenCalledTimes(1);
      expect(active.size).toBe(0);
      stage.destroy();
    } finally {
      vi.useRealTimers();
    }
  });

  it("dispatches RULE_EVAL_STAGE_HYDRATED_EVENT exactly once on final chunk, not on cancel", () => {
    vi.useFakeTimers();
    const eventSpy = vi.fn();
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, eventSpy);
    try {
      const { viewer, stage, mainLayer } = createMockViewer();
      const doc = new Konva.Group({ id: "doc-event" });
      mainLayer.add(doc);
      const shapes = [0, 1, 2, 3].map(
        (i) =>
          new Rect({ id: `r-${i}`, x: 0, y: 0, width: 20, height: 20, parentFileId: "doc-event" })
      );
      const previews = [0, 1, 2, 3].map((i) => {
        const p = new Konva.Rect({ id: `p-${i}`, x: 10, y: 10, width: 20, height: 20 });
        doc.add(p);
        return p;
      });
      const onComplete = vi.fn();
      addAnnotationShapesInChunks(viewer, shapes, previews, "doc-event", onComplete, 2);

      // After first chunk, event should not have fired yet
      expect(eventSpy).not.toHaveBeenCalled();

      // Run timers for the second (final) chunk
      vi.runAllTimers();

      expect(onComplete).toHaveBeenCalledTimes(1);
      expect(eventSpy).toHaveBeenCalledTimes(1);

      // Now verify cancellation does not fire the event
      eventSpy.mockClear();
      const cancel = addAnnotationShapesInChunks(viewer, shapes, previews, "doc-event", vi.fn(), 2);
      cancel();
      vi.runAllTimers();
      expect(eventSpy).not.toHaveBeenCalled();

      stage.destroy();
    } finally {
      document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, eventSpy);
      vi.useRealTimers();
    }
  });
});
