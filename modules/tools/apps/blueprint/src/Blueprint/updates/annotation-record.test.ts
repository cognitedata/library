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
  readAnnotationAsset,
  readAnnotationBox,
  recordAnnotation,
  recordAnnotationAsset,
  sameAsset,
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

  it("is stamped when hydration places a box, whichever way the box was created", () => {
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
    // The preview `FileURL.loadAnnotationsIntoGroup` adds to the page for the annotation.
    const preview = new Konva.Rect({
      x: annotation.x * content.width(),
      y: annotation.y * content.height(),
      width: annotation.width * content.width(),
      height: annotation.height * content.height(),
      stroke: "transparent",
      strokeWidth: 1,
    });
    content.add(preview);
    // Built inline like `useBlueprint`'s added-file hydration does, not via createDiagramAnnotationRect.
    const box = new Rect({
      id: `${annotation.id}-shape-sheet-a`,
      name: "drawing",
      userGenerated: true,
      parentFileId: "sheet-a",
      ...diagramAnnotationPreviewBoundsOnMainLayer(preview, ornate.layers.main),
    });
    stampAnnotationLinkAttrs(box.shape, annotation);

    addAnnotationShapesInChunks(ornate, [box], [preview], "sheet-a");

    const record = readAnnotationBox(box.shape);
    expect(record?.map((n) => Number(n.toFixed(9)))).toEqual([0.31, 0.47, 0.052, 0.019]);
    expect(box.shape.getAttr(ANNOTATION_ASSET_ATTR)).toEqual({
      space: "sp_assets",
      externalId: "P-101",
    });
  });

  it("is not stamped when the preview has no page to measure against", () => {
    const box = new Rect({ id: "box-1", name: "drawing", coreAssetExternalId: "P-1" });
    const unsizedPage = new Konva.Group();
    const preview = new Konva.Rect({ x: 5, y: 5, width: 10, height: 10 });
    unsizedPage.add(preview);
    ornate.layers.main.add(unsizedPage);

    addAnnotationShapesInChunks(ornate, [box], [preview]);

    expect(box.shape.x()).toBe(preview.getClientRect({ relativeTo: ornate.layers.main }).x);
    expect(box.shape.getAttr(ANNOTATION_BOX_ATTR)).toBeUndefined();
    expect(box.shape.getAttr(ANNOTATION_ASSET_ATTR)).toBeUndefined();
  });

  it("is written by apply from the annotation itself, and only for asset annotations", () => {
    const box = new Konva.Rect();
    recordAnnotation(
      box,
      annotationFor("sheet-a", { edge: "e1", x: 0.2, y: 0.3, width: 0.04, height: 0.01 })
    );
    expect(box.getAttrs()).toMatchObject({
      [ANNOTATION_BOX_ATTR]: [0.2, 0.3, 0.04, 0.01],
      [ANNOTATION_ASSET_ATTR]: { space: "sp_assets", externalId: "asset-e1" },
    });

    const unlinked = new Konva.Rect();
    recordAnnotationAsset(unlinked, { metadata: { assetExternalId: "  " } });
    expect(unlinked.getAttr(ANNOTATION_ASSET_ATTR)).toBeUndefined();
  });

  it("reads as absent when missing or malformed, so such boxes count as placed before it", () => {
    const read = (attrs: Record<string, unknown>) => {
      const node = new Konva.Rect(attrs);
      return { box: readAnnotationBox(node), asset: readAnnotationAsset(node) };
    };
    expect(read({})).toEqual({ box: undefined, asset: undefined });
    expect(
      read({ [ANNOTATION_BOX_ATTR]: [0.1, 0.2, 0.3], [ANNOTATION_ASSET_ATTR]: "P-1" })
    ).toEqual({ box: undefined, asset: undefined });
    expect(
      read({
        [ANNOTATION_BOX_ATTR]: [0.1, "0.2", 0.3, 0.4],
        [ANNOTATION_ASSET_ATTR]: { space: "s" },
      })
    ).toEqual({ box: undefined, asset: undefined });
    expect(
      read({
        [ANNOTATION_BOX_ATTR]: [0.1, 0.2, 0.3, 0.4],
        [ANNOTATION_ASSET_ATTR]: { externalId: " P-1 " },
      })
    ).toEqual({ box: [0.1, 0.2, 0.3, 0.4], asset: { externalId: "P-1" } });
  });
});

describe("sameAsset", () => {
  it("matches the external id, and the space only when both sides know it", () => {
    expect(sameAsset({ externalId: "P-1" }, { space: "a", externalId: "P-1" })).toBe(true);
    expect(sameAsset({ space: "a", externalId: "P-1" }, { space: "b", externalId: "P-1" })).toBe(
      false
    );
    expect(sameAsset({ externalId: "P-1" }, { externalId: "P-2" })).toBe(false);
    expect(sameAsset(undefined, { externalId: "P-1" })).toBe(false);
    expect(sameAsset(undefined, undefined)).toBe(true);
  });
});
