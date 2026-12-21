import {
  addAnnotationShapesInChunks,
  diagramAnnotationPreviewBoundsOnMainLayer,
  stampAnnotationLinkAttrs,
} from "@/Blueprint/utils/annotation-canvas";
import type { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  ANNOTATION_ASSET_ATTR,
  ANNOTATION_BOX_ATTR,
  readAnnotationBox,
  recordAnnotation,
} from "./annotation-record";
import { addTestSheet, annotationFor, createTestCanvas } from "./test-fixtures";

describe("annotation record", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("annotation-record-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("stamps box and asset record when hydration places a box", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", x: 120, y: 40, scale: 0.6 });
    const content = sheet.findOne(".pdf-content");
    if (!(content instanceof Konva.Group)) throw new Error("no page content");
    const annotation = annotationFor("sheet-a", {
      edge: "e1",
      x: 0.31,
      y: 0.47,
      width: 0.052,
      height: 0.019,
      asset: "P-101",
    });
    const preview = new Konva.Rect({
      x: annotation.x * content.width(),
      y: annotation.y * content.height(),
      width: annotation.width * content.width(),
      height: annotation.height * content.height(),
    });
    content.add(preview);
    const box = new Rect({
      id: `${annotation.id}-shape-sheet-a`,
      name: "drawing",
      userGenerated: true,
      parentFileId: "sheet-a",
      ...diagramAnnotationPreviewBoundsOnMainLayer(preview, ornate.layers.main),
    });
    stampAnnotationLinkAttrs(box.shape, annotation);
    addAnnotationShapesInChunks(ornate, [box], [preview], "sheet-a");

    expect(readAnnotationBox(box.shape)?.map((n) => Number(n.toFixed(9)))).toEqual([
      0.31, 0.47, 0.052, 0.019,
    ]);
    expect(box.shape.getAttr(ANNOTATION_ASSET_ATTR)).toEqual({
      space: "sp_assets",
      externalId: "P-101",
    });
  });

  it("writes box and asset record directly via recordAnnotation", () => {
    const box = new Konva.Rect();
    recordAnnotation(
      box,
      annotationFor("sheet-a", { edge: "e1", x: 0.2, y: 0.3, width: 0.04, height: 0.01 })
    );
    expect(box.getAttrs()).toMatchObject({
      [ANNOTATION_BOX_ATTR]: [0.2, 0.3, 0.04, 0.01],
      [ANNOTATION_ASSET_ATTR]: { space: "sp_assets", externalId: "asset-e1" },
    });
  });
});
