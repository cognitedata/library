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

describe("isLinkableDrawing", () => {
  it("accepts rectangles, circles, lines and paths the user drew", () => {
    for (const type of ["RECT", "CIRCLE", "LINE", "PATH", "TEXT"]) {
      expect(isLinkableDrawing(drawing({ type }))).toBe(true);
    }
  });

  it("rejects images, documents and shapes the app made", () => {
    expect(isLinkableDrawing(drawing({ type: "IMAGE" }))).toBe(false);
    expect(isLinkableDrawing(drawing({ type: "FILE_URL" }))).toBe(false);
    expect(isLinkableDrawing(drawing({ userGenerated: undefined }))).toBe(false);
    expect(isLinkableDrawing(undefined)).toBe(false);
  });

  it("rejects diagram annotation boxes, also old ones saved without a parentFileId", () => {
    expect(isLinkableDrawing(diagramBox())).toBe(false);
    expect(isLinkableDrawing(diagramBox({ id: "ann-1-shape", parentFileId: undefined }))).toBe(
      false
    );
    expect(isLinkableDrawing(diagramBox({ id: "ann-1-shape-file-1", parentFileId: "" }))).toBe(
      false
    );
  });

  it("rejects time series shapes stacked on an asset", () => {
    expect(isLinkableDrawing(chip({ parentAssetShapeId: "asset-shape" }))).toBe(false);
  });
});

describe("linked drawings", () => {
  it("treats a drawing with an asset as linked, with or without the marker", () => {
    expect(isAssetLinkedDrawing(drawing({ coreAssetExternalId: "pump-1" }))).toBe(true);
    expect(
      isAssetLinkedDrawing(drawing({ coreAssetExternalId: "pump-1", [MANUAL_LINK_ATTR]: "asset" }))
    ).toBe(true);
    expect(linkedDrawingKind(drawing({ type: "LINE", coreAssetExternalId: "pump-1" }))).toBe(
      "asset"
    );
  });

  it("needs the marker for a time series link, so chips never count", () => {
    expect(isTimeseriesLinkedDrawing(chip())).toBe(false);
    expect(isTimeseriesLinkedDrawing(chip({ [MANUAL_LINK_ATTR]: "timeseries" }))).toBe(true);
    expect(linkedDrawingKind(chip({ [MANUAL_LINK_ATTR]: "timeseries", type: "CIRCLE" }))).toBe(
      "timeseries"
    );
    expect(linkedDrawingKind(chip())).toBeUndefined();
  });

  it("does not count blank ids or unlinked drawings", () => {
    expect(linkedDrawingKind(drawing())).toBeUndefined();
    expect(linkedDrawingKind(drawing({ coreAssetExternalId: "  " }))).toBeUndefined();
    expect(
      isTimeseriesLinkedDrawing(
        drawing({ [MANUAL_LINK_ATTR]: "timeseries", coreTimeseriesExternalId: "" })
      )
    ).toBe(false);
  });

  it("does not treat a shape with both links as an asset link", () => {
    expect(
      isAssetLinkedDrawing(
        drawing({ coreAssetExternalId: "pump-1", coreTimeseriesExternalId: "t" })
      )
    ).toBe(false);
  });
});

describe("isTimeSeriesChip", () => {
  it("is every time series shape except the marked ones", () => {
    expect(isTimeSeriesChip(chip())).toBe(true);
    expect(isTimeSeriesChip(chip({ parentAssetShapeId: "asset-shape" }))).toBe(true);
    expect(isTimeSeriesChip(chip({ [MANUAL_LINK_ATTR]: "timeseries" }))).toBe(false);
    expect(isTimeSeriesChip(drawing())).toBe(false);
  });
});

describe("asset annotation targets", () => {
  it("covers diagram boxes and asset-linked drawings only", () => {
    expect(isDiagramAnnotationBox(diagramBox())).toBe(true);
    expect(isAssetAnnotationTarget(diagramBox())).toBe(true);
    expect(isAssetAnnotationTarget(drawing({ coreAssetExternalId: "pump-1" }))).toBe(true);
    expect(isAssetAnnotationTarget(drawing())).toBe(false);
    expect(isAssetAnnotationTarget(chip())).toBe(false);
    expect(isAssetAnnotationTarget(chip({ [MANUAL_LINK_ATTR]: "timeseries" }))).toBe(false);
  });

  it("leaves time series shapes on a document out of the diagram boxes", () => {
    expect(isDiagramAnnotationBox(chip({ parentFileId: "file-1" }))).toBe(false);
    expect(isDiagramAnnotationBox(diagramBox({ parentAssetShapeId: "x" }))).toBe(false);
  });
});

describe("isStrokeOnlyDrawing", () => {
  it("is true for lines and paths", () => {
    expect(isStrokeOnlyDrawing(drawing({ type: "LINE" }))).toBe(true);
    expect(isStrokeOnlyDrawing(drawing({ type: "PATH" }))).toBe(true);
    expect(isStrokeOnlyDrawing(drawing({ type: "CIRCLE" }))).toBe(false);
  });
});
