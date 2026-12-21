import {
  canonicalDiagramAnnotationId,
  extractDiagramAnnotationIdFromShapeKey,
  findKonvaNodeById,
  isDiagramAnnotationSuppressed,
  mergeSuppressedDiagramAnnotationIdsIntoExport,
  suppressDiagramAnnotationsInExport,
} from "@/Blueprint/utils/annotation-canvas";
import type Konva from "konva";
import { describe, expect, it } from "vitest";

describe("annotation-canvas-delete", () => {
  it("finds Konva nodes with colons in id or via attrs.id", () => {
    const shapeId = "mig:ann:abc-123-shape";
    const node = { id: () => "random", attrs: { id: shapeId } } as Konva.Node;
    const stage = {
      findOne: () => undefined,
      find: (predicate: (n: Konva.Node) => boolean) => (predicate(node) ? [node] : []),
    } as unknown as Konva.Stage;
    expect(findKonvaNodeById(stage, shapeId)).toBe(node);
  });

  it("extracts and canonicalizes diagram annotation ids", () => {
    expect(extractDiagramAnnotationIdFromShapeKey("mig:ann:123-shape-file-abc", "file-abc")).toBe(
      "mig:ann:123"
    );
    const fileId = "file-1";
    const annId = "ann-1";
    expect(canonicalDiagramAnnotationId(`${fileId}-${annId}`, fileId)).toBe(annId);
    expect(canonicalDiagramAnnotationId(`__shape__-${annId}`, fileId)).toBe(annId);
    expect(isDiagramAnnotationSuppressed(new Set([annId]), `${fileId}-${annId}`, fileId)).toBe(
      true
    );
    expect(isDiagramAnnotationSuppressed(new Set([annId]), `${fileId}-other`, fileId)).toBe(false);
  });

  it("stores and merges suppressed annotation tombstones on FILE_URL shapes", () => {
    const next = suppressDiagramAnnotationsInExport(
      [{ className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] }],
      [{ parentFileId: "file-1", annotationId: "ann-1" }]
    );
    expect(next[0].attrs.suppressedDiagramAnnotationIds).toEqual(["ann-1"]);

    const merged = mergeSuppressedDiagramAnnotationIdsIntoExport(
      [{ className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] }],
      next
    );
    expect(merged[0].attrs.suppressedDiagramAnnotationIds).toEqual(["ann-1"]);
  });
});
