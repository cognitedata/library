import { describe, expect, it } from "vitest";
import {
  MANUAL_LINK_ATTR,
  isAssetAnnotationTarget,
  isAssetLinkedDrawing,
  isDiagramAnnotationBox,
  isLinkableDrawing,
  isStrokeOnlyDrawing,
  isTimeSeriesChip,
  isTimeseriesLinkedDrawing,
  linkedDrawingKind,
} from "./annotation-targets";

const drawing = (attrs: Record<string, unknown> = {}) => ({
  id: "d0c4a8e2-1f3b-4c5d-9e6f-7a8b9c0d1e2f",
  userGenerated: true,
  name: "drawing",
  type: "RECT",
  ...attrs,
});

const diagramBox = (attrs: Record<string, unknown> = {}) => ({
  id: "ann-1-shape-file-1",
  userGenerated: true,
  name: "drawing",
  type: "RECT",
  parentFileId: "file-1",
  coreAssetExternalId: "pump-1",
  ...attrs,
});

const chip = (attrs: Record<string, unknown> = {}) => ({
  id: "chip-1",
  userGenerated: true,
  name: "drawing",
  type: "RECT",
  coreTimeseriesExternalId: "ts-1",
  ...attrs,
});

describe("annotation-targets", () => {
  it("classifies linkable drawings and excludes documents, diagram boxes, and stacked chips", () => {
    for (const type of ["RECT", "CIRCLE", "LINE", "PATH", "TEXT"]) {
      expect(isLinkableDrawing(drawing({ type }))).toBe(true);
    }
    expect(isLinkableDrawing(drawing({ type: "FILE_URL" }))).toBe(false);
    expect(isLinkableDrawing(diagramBox())).toBe(false);
    expect(isLinkableDrawing(chip({ parentAssetShapeId: "asset-shape" }))).toBe(false);
  });

  it("distinguishes asset-linked drawings, timeseries-linked drawings, and chips", () => {
    expect(isAssetLinkedDrawing(drawing({ coreAssetExternalId: "pump-1" }))).toBe(true);
    expect(linkedDrawingKind(drawing({ type: "LINE", coreAssetExternalId: "pump-1" }))).toBe(
      "asset"
    );
    expect(isTimeseriesLinkedDrawing(chip())).toBe(false);
    expect(isTimeseriesLinkedDrawing(chip({ [MANUAL_LINK_ATTR]: "timeseries" }))).toBe(true);
    expect(isTimeSeriesChip(chip())).toBe(true);
    expect(isTimeSeriesChip(chip({ [MANUAL_LINK_ATTR]: "timeseries" }))).toBe(false);
    expect(isDiagramAnnotationBox(diagramBox())).toBe(true);
    expect(isAssetAnnotationTarget(diagramBox())).toBe(true);
    expect(isAssetAnnotationTarget(chip())).toBe(false);
    expect(isStrokeOnlyDrawing(drawing({ type: "LINE" }))).toBe(true);
    expect(isStrokeOnlyDrawing(drawing({ type: "CIRCLE" }))).toBe(false);
  });
});
