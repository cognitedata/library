import {
  ANNOTATION_DEFAULT_STROKE,
  allocateDiagramLinkedShapeId,
  annotationHasDrawableLink,
  annotationPassesFilters,
  annotationStrokeStyle,
  applyDiagramAnnotationSuppressionsOnStage,
  canonicalDiagramAnnotationId,
  diagramAnnotationPreviewBoundsOnMainLayer,
  extractDiagramAnnotationIdFromShapeKey,
  findKonvaNodeById,
  getSuppressedDiagramAnnotationIdsForFile,
  isDiagramAnnotationSuppressed,
  mergeSuppressedDiagramAnnotationIdsIntoExport,
  stampAnnotationLinkAttrs,
  stampSuppressedDiagramAnnotationsFromOrnateShapes,
  suppressDiagramAnnotationsInExport,
} from "@/Blueprint/utils/annotation-canvas";
import type { OrnateFileAnnotation } from "@/ornate";
import type Konva from "konva";
import { describe, expect, it, vi } from "vitest";

describe("findKonvaNodeById", () => {
  it("finds nodes when id contains colons", () => {
    const shapeId = "mig:ann:abc-123-shape";
    const node = { id: () => shapeId } as Konva.Node;
    const stage = {
      findOne: (_selector?: string) => undefined,
      find: (predicate: (n: Konva.Node) => boolean) => (predicate(node) ? [node] : []),
    } as unknown as Konva.Stage;

    expect(findKonvaNodeById(stage, shapeId)).toBe(node);
    expect(stage.findOne(`#${shapeId}`)).toBeUndefined();
  });

  it("finds nodes by attrs.id when it differs from Konva id()", () => {
    const attrsId = "mig:ann:abc-123-shape";
    const node = {
      id: () => "random-konva-uuid",
      attrs: { id: attrsId },
    } as Konva.Node;
    const stage = {
      find: (predicate: (n: Konva.Node) => boolean) => (predicate(node) ? [node] : []),
    } as unknown as Konva.Stage;

    expect(findKonvaNodeById(stage, attrsId)).toBe(node);
    expect(findKonvaNodeById(stage, "random-konva-uuid")).toBe(node);
  });
});

describe("extractDiagramAnnotationIdFromShapeKey", () => {
  it("parses canonical diagram shape ids", () => {
    expect(extractDiagramAnnotationIdFromShapeKey("mig:ann:123-shape-file-abc", "file-abc")).toBe(
      "mig:ann:123"
    );
  });

  it("parses legacy prefixed diagram shape ids", () => {
    expect(
      extractDiagramAnnotationIdFromShapeKey("file-abc-mig:ann:456-shape-file-abc", "file-abc")
    ).toBe("mig:ann:456");
  });
});

describe("suppressDiagramAnnotationsInExport", () => {
  it("stores suppressed ids on the parent FILE_URL shape", () => {
    const next = suppressDiagramAnnotationsInExport(
      [
        {
          className: "Group",
          attrs: { id: "file-1", type: "FILE_URL" },
          children: [],
        },
      ],
      [{ parentFileId: "file-1", annotationId: "ann-1" }]
    );
    expect(next[0].attrs.suppressedDiagramAnnotationIds).toEqual(["ann-1"]);
  });
});

describe("canonicalDiagramAnnotationId", () => {
  const fileId = "72a64390-b6ad-4ca5-bd4c-4b60a305e14f";
  const annId = "26201619-fb15-44c3-a3cd-32a5a25327e9";

  it("strips FILE_URL shape prefix from runtime annotation ids", () => {
    expect(canonicalDiagramAnnotationId(`${fileId}-${annId}`, fileId)).toBe(annId);
  });

  it("strips __shape__ placeholder prefix", () => {
    expect(canonicalDiagramAnnotationId(`__shape__-${annId}`, fileId)).toBe(annId);
  });

  it("returns bare ids unchanged", () => {
    expect(canonicalDiagramAnnotationId(annId, fileId)).toBe(annId);
  });
});

describe("isDiagramAnnotationSuppressed", () => {
  const fileId = "72a64390-b6ad-4ca5-bd4c-4b60a305e14f";
  const annId = "26201619-fb15-44c3-a3cd-32a5a25327e9";
  const suppressed = new Set([annId]);

  it("matches file-prefixed runtime annotation id against bare tombstone", () => {
    expect(isDiagramAnnotationSuppressed(suppressed, `${fileId}-${annId}`, fileId)).toBe(true);
  });

  it("does not match unrelated annotations", () => {
    expect(isDiagramAnnotationSuppressed(suppressed, `${fileId}-other-annotation-id`, fileId)).toBe(
      false
    );
  });
});

describe("mergeSuppressedDiagramAnnotationIdsIntoExport", () => {
  it("carries tombstones from DMS ornateShapes into a live canvas export", () => {
    const merged = mergeSuppressedDiagramAnnotationIdsIntoExport(
      [
        {
          className: "Group",
          attrs: { id: "file-1", type: "FILE_URL" },
          children: [],
        },
      ],
      [
        {
          className: "Group",
          attrs: {
            id: "file-1",
            type: "FILE_URL",
            suppressedDiagramAnnotationIds: ["ann-1"],
          },
          children: [],
        },
      ]
    );
    expect(merged[0].attrs.suppressedDiagramAnnotationIds).toEqual(["ann-1"]);
  });
});

describe("getSuppressedDiagramAnnotationIdsForFile", () => {
  it("reads suppressed ids from flattened export", () => {
    const ids = getSuppressedDiagramAnnotationIdsForFile(
      {
        externalId: "bp-1",
        name: "bp",
        createdBy: { email: "a@b.com", role: "editor" },
        lastOpened: 0,
        nonPDFFiles: [],
        ornateShapes: [
          {
            className: "Group",
            attrs: {
              id: "file-1",
              type: "FILE_URL",
              suppressedDiagramAnnotationIds: ["ann-1", "ann-2"],
            },
            children: [],
          },
        ],
        timeSeriesTags: [],
      },
      "file-1"
    );
    expect([...ids]).toEqual(["ann-1", "ann-2"]);
  });

  it("merges suppressed ids from live stage FILE_URL node", () => {
    const fileId = "file-1";
    const fileNode = {
      id: () => fileId,
      attrs: { id: fileId },
      getAttr: vi.fn().mockReturnValue(["ann-stage"]),
    } as unknown as Konva.Node;
    const stage = {
      find: (predicate: (n: Konva.Node) => boolean) => (predicate(fileNode) ? [fileNode] : []),
    } as unknown as Konva.Stage;

    const ids = getSuppressedDiagramAnnotationIdsForFile(undefined, fileId, stage);
    expect([...ids]).toEqual(["ann-stage"]);
  });
});

describe("annotationPassesFilters", () => {
  const base: OrnateFileAnnotation = {
    id: "ann-1",
    resourceType: "asset",
    metadata: { assetExternalId: "A-1", status: "approved" },
  } as OrnateFileAnnotation;

  it("accepts approved asset annotations with external id", () => {
    expect(annotationPassesFilters(base)).toBe(true);
  });

  it("rejects rejected, unknown, and asset annotations without external id", () => {
    expect(
      annotationPassesFilters({
        ...base,
        metadata: { ...base.metadata, status: "rejected" },
      })
    ).toBe(false);
    expect(annotationPassesFilters({ ...base, resourceType: "unknown" })).toBe(false);
    expect(
      annotationPassesFilters({
        ...base,
        metadata: { status: "approved" },
      })
    ).toBe(false);
  });
});

describe("annotationStrokeStyle", () => {
  it("returns stroke styles per resource type", () => {
    expect(annotationStrokeStyle({ resourceType: "timeseries" } as OrnateFileAnnotation)).toEqual({
      stroke: "#0066CC",
    });
    expect(annotationStrokeStyle({ resourceType: "file" } as OrnateFileAnnotation)).toEqual({
      stroke: "#9900CC",
      dash: [4, 4],
    });
    expect(annotationStrokeStyle({ resourceType: "asset" } as OrnateFileAnnotation)).toEqual({
      stroke: ANNOTATION_DEFAULT_STROKE,
    });
  });
});

describe("annotationHasDrawableLink", () => {
  it("returns true only for asset annotations with external id", () => {
    expect(
      annotationHasDrawableLink({
        resourceType: "asset",
        metadata: { assetExternalId: "A-1" },
      } as OrnateFileAnnotation)
    ).toBe(true);
    expect(
      annotationHasDrawableLink({
        resourceType: "timeseries",
        metadata: { timeseriesExternalId: "TS-1" },
      } as OrnateFileAnnotation)
    ).toBe(false);
  });
});

describe("stampAnnotationLinkAttrs", () => {
  it("stamps asset, timeseries, and file attrs on rect shape", () => {
    const attrs = new Map<string, unknown>();
    const rect = {
      setAttr: (key: string, value: unknown) => attrs.set(key, value),
    } as unknown as Konva.Node;

    stampAnnotationLinkAttrs(rect, {
      resourceType: "asset",
      metadata: { assetExternalId: "A-1", assetSpace: "s1", text: "Pump" },
    } as OrnateFileAnnotation);
    stampAnnotationLinkAttrs(rect, {
      resourceType: "timeseries",
      metadata: { timeseriesExternalId: "TS-1", timeseriesSpace: "s2", text: "Tag" },
    } as OrnateFileAnnotation);
    stampAnnotationLinkAttrs(rect, {
      resourceType: "file",
      metadata: { fileExternalId: "F-1", fileSpace: "s3" },
    } as OrnateFileAnnotation);

    expect(attrs.get("coreAssetExternalId")).toBe("A-1");
    expect(attrs.get("coreTimeseriesExternalId")).toBe("TS-1");
    expect(attrs.get("coreFileExternalId")).toBe("F-1");
  });
});

describe("allocateDiagramLinkedShapeId", () => {
  it("returns primary id when stage is undefined", () => {
    expect(allocateDiagramLinkedShapeId(undefined, "ann-1", "file-1")).toEqual({
      shapeId: "ann-1-shape",
      skip: false,
    });
  });

  it("skips when canonical or legacy shape already exists", () => {
    const canonicalId = "ann-1-shape-file-1";
    const stage = {
      find: (predicate: (n: Konva.Node) => boolean) =>
        predicate({ id: () => canonicalId, attrs: { id: canonicalId } } as Konva.Node)
          ? [{ id: () => canonicalId, attrs: { id: canonicalId } }]
          : [],
    } as unknown as Konva.Stage;

    expect(allocateDiagramLinkedShapeId(stage, "ann-1", "file-1")).toEqual({
      shapeId: canonicalId,
      skip: true,
    });
  });
});

describe("diagramAnnotationPreviewBoundsOnMainLayer", () => {
  it("uses client rect relative to main layer when available", () => {
    const mainLayer = {} as Konva.Layer;
    const konvaShape = {
      getClientRect: vi.fn().mockReturnValue({ x: 1, y: 2, width: 3, height: 4 }),
    } as unknown as Konva.Node;

    expect(diagramAnnotationPreviewBoundsOnMainLayer(konvaShape, mainLayer)).toEqual({
      x: 1,
      y: 2,
      width: 3,
      height: 4,
    });
  });

  it("falls back to parent offset when main layer is missing", () => {
    const konvaShape = {
      x: () => 5,
      y: () => 6,
      width: () => 7,
      height: () => 8,
      getParent: () => ({ x: () => 1, y: () => 2 }),
    } as unknown as Konva.Node;

    expect(diagramAnnotationPreviewBoundsOnMainLayer(konvaShape, undefined)).toEqual({
      x: 6,
      y: 8,
      width: 7,
      height: 8,
    });
  });
});

describe("applyDiagramAnnotationSuppressionsOnStage", () => {
  it("stamps suppressed ids onto FILE_URL nodes", () => {
    const attrs = new Map<string, unknown>();
    const fileNode = {
      id: () => "file-1",
      attrs: { id: "file-1" },
      getAttr: (key: string) => attrs.get(key),
      setAttr: (key: string, value: unknown) => attrs.set(key, value),
    } as unknown as Konva.Node;
    const stage = {
      find: (predicate: (n: Konva.Node) => boolean) => (predicate(fileNode) ? [fileNode] : []),
    } as unknown as Konva.Stage;

    applyDiagramAnnotationSuppressionsOnStage(stage, [
      { parentFileId: "file-1", annotationId: "ann-1" },
    ]);

    expect(attrs.get("suppressedDiagramAnnotationIds")).toEqual(["ann-1"]);
  });
});

describe("stampSuppressedDiagramAnnotationsFromOrnateShapes", () => {
  it("applies persisted tombstones to stage nodes", () => {
    const attrs = new Map<string, unknown>();
    const fileNode = {
      id: () => "file-1",
      attrs: { id: "file-1", type: "FILE_URL" },
      getAttr: (key: string) => attrs.get(key),
      setAttr: (key: string, value: unknown) => attrs.set(key, value),
    } as unknown as Konva.Node;
    const stage = {
      find: (predicate: (n: Konva.Node) => boolean) => (predicate(fileNode) ? [fileNode] : []),
    } as unknown as Konva.Stage;

    stampSuppressedDiagramAnnotationsFromOrnateShapes(stage, [
      {
        className: "Group",
        attrs: { id: "file-1", type: "FILE_URL", suppressedDiagramAnnotationIds: ["ann-2"] },
        children: [],
      },
    ]);

    expect(attrs.get("suppressedDiagramAnnotationIds")).toEqual(["ann-2"]);
  });
});

describe("extractDiagramAnnotationIdFromShapeKey primary suffix", () => {
  it("parses primary -shape suffix without parent file id", () => {
    expect(extractDiagramAnnotationIdFromShapeKey("mig:ann:123-shape")).toBe("mig:ann:123");
  });
});
