import type { OrnateFileAnnotation } from "@/ornate";
import Konva from "konva";
import { describe, expect, it } from "vitest";
import {
  allocateDiagramLinkedShapeId,
  annotationPassesFilters,
  canonicalDiagramAnnotationId,
  isDiagramAnnotationSuppressed,
  mergeSuppressedDiagramAnnotationIdsIntoExport,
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

describe("annotation-canvas", () => {
  it("filters approved asset annotations and rejects rejected/unknown ones", () => {
    expect(annotationPassesFilters(annotation())).toBe(true);
    expect(annotationPassesFilters(annotation({ metadata: { status: "rejected" } }))).toBe(false);
    expect(annotationPassesFilters(annotation({ resourceType: "unknown" }))).toBe(false);
  });

  it("stamps asset, timeseries, and file link attrs on Konva rects", () => {
    const tsRect = new Konva.Rect();
    stampAnnotationLinkAttrs(
      tsRect,
      annotation({
        resourceType: "timeseries",
        metadata: { timeseriesExternalId: "ts-1", timeseriesSpace: "sp_ts", text: "Pressure" },
      })
    );
    expect(tsRect.getAttr("coreTimeseriesExternalId")).toBe("ts-1");
    expect(tsRect.getAttr("coreTimeseriesName")).toBe("Pressure");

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

  it("allocates canonical diagram linked shape ids and handles suppression tombstones", () => {
    expect(allocateDiagramLinkedShapeId(undefined, "ann-1", "file-1")).toEqual({
      shapeId: "ann-1-shape",
      skip: false,
    });
    expect(canonicalDiagramAnnotationId("file-1-ann-1", "file-1")).toBe("ann-1");
    expect(isDiagramAnnotationSuppressed(new Set(["ann-1"]), "file-1-ann-1", "file-1")).toBe(true);

    const suppressed = suppressDiagramAnnotationsInExport(
      [{ className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] }],
      [{ parentFileId: "file-1", annotationId: "ann-1" }]
    );
    const merged = mergeSuppressedDiagramAnnotationIdsIntoExport(
      [{ className: "Group", attrs: { id: "file-1", type: "FILE_URL" }, children: [] }],
      suppressed
    );
    expect(merged[0].attrs.suppressedDiagramAnnotationIds).toEqual(["ann-1"]);
  });
});
