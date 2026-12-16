import { renderHook } from "@testing-library/react";
import Konva from "konva";
import { beforeEach, describe, expect, it } from "vitest";

import { isUserHidden } from "@/ornate/visibility";
import {
  ALL_LAYERS_VISIBLE,
  type CanvasLayerStatus,
  getLayerNodes,
  isDiagramAnnotation,
  isTimeseriesDrawing,
  reapplyHiddenLayers,
  setLayerVisible,
} from "./layers";
import { useReapplyHiddenLayers } from "./useReapplyHiddenLayers";

describe("layers classification", () => {
  let stage: Konva.Stage;
  let layer: Konva.Layer;

  beforeEach(() => {
    stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    layer = new Konva.Layer();
    stage.add(layer);
  });

  it("classifies diagram annotation rect as annotation (and not drawing or timeseries)", () => {
    const annotRect = new Konva.Rect({
      id: "ann-1-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    layer.add(annotRect);

    expect(isDiagramAnnotation(annotRect)).toBe(true);
    expect(isTimeseriesDrawing(annotRect)).toBe(false);

    expect(getLayerNodes(stage, "annotation")).toContain(annotRect);
    expect(getLayerNodes(stage, "drawing")).not.toContain(annotRect);
    expect(getLayerNodes(stage, "timeseries")).not.toContain(annotRect);
  });

  it("classifies preview .annotation as annotation (and not drawing or timeseries)", () => {
    const preview = new Konva.Rect({
      id: "ann-preview-1",
      name: "annotation",
      type: "FILE_ANNOTATION",
    });
    layer.add(preview);

    expect(isDiagramAnnotation(preview)).toBe(true);
    expect(isTimeseriesDrawing(preview)).toBe(false);

    expect(getLayerNodes(stage, "annotation")).toContain(preview);
    expect(getLayerNodes(stage, "drawing")).not.toContain(preview);
    expect(getLayerNodes(stage, "timeseries")).not.toContain(preview);
  });

  it("classifies user rect in drawings wrapper as drawing and excludes the wrapper Group itself", () => {
    const wrapper = new Konva.Group({
      id: "drawings-file-1",
      type: "GROUP",
      wrapsFileId: "file-1",
    });
    const userRect = new Konva.Rect({
      id: "user-rect-1",
      name: "drawing",
      groupId: "file-1",
    });
    wrapper.add(userRect);
    layer.add(wrapper);

    expect(isDiagramAnnotation(userRect)).toBe(false);
    expect(isTimeseriesDrawing(userRect)).toBe(false);

    const drawingNodes = getLayerNodes(stage, "drawing");
    expect(drawingNodes).toContain(userRect);
    expect(drawingNodes).not.toContain(wrapper);
    expect(getLayerNodes(stage, "annotation")).not.toContain(userRect);
    expect(getLayerNodes(stage, "timeseries")).not.toContain(userRect);
  });

  it("classifies timeseries box as timeseries (and not drawing or annotation)", () => {
    const tsBox = new Konva.Rect({
      id: "ts-box-1",
      name: "drawing",
      coreTimeseriesExternalId: "ts-101",
    });
    layer.add(tsBox);

    expect(isTimeseriesDrawing(tsBox)).toBe(true);
    expect(isDiagramAnnotation(tsBox)).toBe(false);

    expect(getLayerNodes(stage, "timeseries")).toContain(tsBox);
    expect(getLayerNodes(stage, "drawing")).not.toContain(tsBox);
    expect(getLayerNodes(stage, "annotation")).not.toContain(tsBox);
  });

  it("classifies timeseries decoration as timeseries (and not drawing or annotation)", () => {
    const tsBox = new Konva.Rect({
      id: "ts-box-1",
      name: "drawing",
      coreTimeseriesExternalId: "ts-101",
    });
    const tsDecoration = new Konva.Text({
      id: "ts-text-1",
      decorationOf: "ts-box-1",
      text: "42.5 C",
    });
    layer.add(tsBox);
    layer.add(tsDecoration);

    expect(getLayerNodes(stage, "timeseries")).toContain(tsDecoration);
    expect(getLayerNodes(stage, "drawing")).not.toContain(tsDecoration);
    expect(getLayerNodes(stage, "annotation")).not.toContain(tsDecoration);
  });

  describe("asset annotation behavior", () => {
    it("classifies diagram-linked asset annotation rect as annotation", () => {
      const diagramAssetAnnot = new Konva.Rect({
        id: "ann-asset-1-shape-file-1",
        name: "drawing",
        parentFileId: "file-1",
        coreAssetExternalId: "pump-01",
      });
      layer.add(diagramAssetAnnot);

      expect(isDiagramAnnotation(diagramAssetAnnot)).toBe(true);
      expect(isTimeseriesDrawing(diagramAssetAnnot)).toBe(false);

      expect(getLayerNodes(stage, "annotation")).toContain(diagramAssetAnnot);
      expect(getLayerNodes(stage, "drawing")).not.toContain(diagramAssetAnnot);
      expect(getLayerNodes(stage, "timeseries")).not.toContain(diagramAssetAnnot);
    });

    it("classifies standalone canvas asset box (no parentFileId) as drawing", () => {
      const canvasAssetBox = new Konva.Rect({
        id: "canvas-box-1",
        name: "drawing",
        coreAssetExternalId: "pump-01",
      });
      layer.add(canvasAssetBox);

      expect(isDiagramAnnotation(canvasAssetBox)).toBe(false);
      expect(isTimeseriesDrawing(canvasAssetBox)).toBe(false);

      expect(getLayerNodes(stage, "drawing")).toContain(canvasAssetBox);
      expect(getLayerNodes(stage, "annotation")).not.toContain(canvasAssetBox);
      expect(getLayerNodes(stage, "timeseries")).not.toContain(canvasAssetBox);
    });

    it("classifies shape with parentAssetShapeId without timeseries as drawing", () => {
      const childOfAsset = new Konva.Rect({
        id: "child-shape-1",
        name: "drawing",
        parentAssetShapeId: "parent-asset-1",
      });
      layer.add(childOfAsset);

      expect(isDiagramAnnotation(childOfAsset)).toBe(false);
      expect(isTimeseriesDrawing(childOfAsset)).toBe(false);

      expect(getLayerNodes(stage, "drawing")).toContain(childOfAsset);
      expect(getLayerNodes(stage, "annotation")).not.toContain(childOfAsset);
      expect(getLayerNodes(stage, "timeseries")).not.toContain(childOfAsset);
    });

    it("puts drawings and text linked to an asset under Annotations, time series ones under Time series", () => {
      const linkedRect = new Konva.Rect({
        id: "linked-rect",
        name: "drawing",
        type: "RECT",
        userGenerated: true,
        coreAssetExternalId: "pump-01",
      });
      const linkedText = new Konva.Text({
        id: "linked-text",
        name: "drawing",
        type: "TEXT",
        coreAssetExternalId: "pump-01",
      });
      const tsLinkedRect = new Konva.Rect({
        id: "ts-linked-rect",
        name: "drawing",
        type: "RECT",
        userGenerated: true,
        manualLink: "timeseries",
        coreTimeseriesExternalId: "ts-1",
      });
      layer.add(linkedRect, linkedText, tsLinkedRect);

      expect(getLayerNodes(stage, "annotation")).toEqual(
        expect.arrayContaining([linkedRect, linkedText])
      );
      expect(getLayerNodes(stage, "drawing")).not.toContain(linkedRect);
      expect(getLayerNodes(stage, "drawing")).not.toContain(linkedText);
      expect(getLayerNodes(stage, "annotation")).not.toContain(tsLinkedRect);
      expect(getLayerNodes(stage, "timeseries")).toContain(tsLinkedRect);

      setLayerVisible(stage, "annotation", false);
      expect(isUserHidden(linkedRect)).toBe(true);
      expect(isUserHidden(linkedText)).toBe(true);
      expect(isUserHidden(tsLinkedRect)).toBe(false);
    });

    it("classifies shape with parentAssetShapeId and coreTimeseriesExternalId as timeseries", () => {
      const tsOnAsset = new Konva.Rect({
        id: "ts-child-1",
        name: "drawing",
        parentAssetShapeId: "parent-asset-1",
        coreTimeseriesExternalId: "ts-202",
      });
      layer.add(tsOnAsset);

      expect(isTimeseriesDrawing(tsOnAsset)).toBe(true);
      expect(isDiagramAnnotation(tsOnAsset)).toBe(false);

      expect(getLayerNodes(stage, "timeseries")).toContain(tsOnAsset);
      expect(getLayerNodes(stage, "drawing")).not.toContain(tsOnAsset);
      expect(getLayerNodes(stage, "annotation")).not.toContain(tsOnAsset);
    });
  });
});

describe("setLayerVisible", () => {
  let stage: Konva.Stage;
  let layer: Konva.Layer;
  let annotRect: Konva.Rect;
  let previewRect: Konva.Rect;
  let userDrawing: Konva.Rect;
  let tsBox: Konva.Rect;
  let tsDeco: Konva.Text;

  beforeEach(() => {
    stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    layer = new Konva.Layer();
    stage.add(layer);

    annotRect = new Konva.Rect({
      id: "ann-1-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    previewRect = new Konva.Rect({
      id: "ann-prev",
      name: "annotation",
    });
    userDrawing = new Konva.Rect({
      id: "user-rect-1",
      name: "drawing",
    });
    tsBox = new Konva.Rect({
      id: "ts-1",
      name: "drawing",
      coreTimeseriesExternalId: "ts-ext-1",
    });
    tsDeco = new Konva.Text({
      id: "ts-deco-1",
      decorationOf: "ts-1",
    });

    layer.add(annotRect, previewRect, userDrawing, tsBox, tsDeco);
  });

  it("hiding annotations hides both diagram annotation rect and preview without affecting drawings or TS", () => {
    setLayerVisible(stage, "annotation", false);

    expect(annotRect.visible()).toBe(false);
    expect(previewRect.visible()).toBe(false);
    expect(isUserHidden(annotRect)).toBe(true);
    expect(isUserHidden(previewRect)).toBe(true);

    expect(userDrawing.visible()).toBe(true);
    expect(isUserHidden(userDrawing)).toBe(false);
    expect(tsBox.visible()).toBe(true);
    expect(isUserHidden(tsBox)).toBe(false);

    setLayerVisible(stage, "annotation", true);
    expect(annotRect.visible()).toBe(true);
    expect(previewRect.visible()).toBe(true);
    expect(isUserHidden(annotRect)).toBe(false);
    expect(isUserHidden(previewRect)).toBe(false);
  });

  it("hiding drawings hides user drawing without affecting diagram annotations or TS", () => {
    setLayerVisible(stage, "drawing", false);

    expect(userDrawing.visible()).toBe(false);
    expect(isUserHidden(userDrawing)).toBe(true);

    expect(annotRect.visible()).toBe(true);
    expect(previewRect.visible()).toBe(true);
    expect(isUserHidden(annotRect)).toBe(false);
    expect(tsBox.visible()).toBe(true);
    expect(isUserHidden(tsBox)).toBe(false);
  });

  it("hiding timeseries hides TS boxes and decorations without affecting drawings or annotations", () => {
    setLayerVisible(stage, "timeseries", false);

    expect(tsBox.visible()).toBe(false);
    expect(tsDeco.visible()).toBe(false);
    expect(isUserHidden(tsBox)).toBe(true);
    expect(isUserHidden(tsDeco)).toBe(true);

    expect(annotRect.visible()).toBe(true);
    expect(previewRect.visible()).toBe(true);
    expect(userDrawing.visible()).toBe(true);
  });
});

describe("reapplyHiddenLayers", () => {
  let stage: Konva.Stage;
  let layer: Konva.Layer;

  beforeEach(() => {
    stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    layer = new Konva.Layer();
    stage.add(layer);
  });

  it("does nothing and returns false when all layers are visible", () => {
    const annot = new Konva.Rect({
      id: "ann-1-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    layer.add(annot);

    const changed = reapplyHiddenLayers(stage, ALL_LAYERS_VISIBLE);
    expect(changed).toBe(false);
    expect(annot.visible()).toBe(true);
    expect(isUserHidden(annot)).toBe(false);
  });

  it("leaves a newly drawn shape visible while Drawings are hidden", () => {
    const drawn = new Konva.Rect({ id: "user-rect", name: "drawing" });
    layer.add(drawn);

    const changed = reapplyHiddenLayers(stage, { ...ALL_LAYERS_VISIBLE, drawing: false });
    expect(changed).toBe(false);
    expect(isUserHidden(drawn)).toBe(false);
  });

  it("re-applies hidden state to newly arrived annotation nodes without un-hiding existing nodes", () => {
    const annot1 = new Konva.Rect({
      id: "ann-1-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    layer.add(annot1);

    const status: CanvasLayerStatus = {
      annotation: false,
      timeseries: true,
      drawing: true,
    };
    setLayerVisible(stage, "annotation", false);
    expect(isUserHidden(annot1)).toBe(true);

    // Later chunk arrives with a new annotation
    const annot2 = new Konva.Rect({
      id: "ann-2-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    const drawing = new Konva.Rect({
      id: "user-draw-1",
      name: "drawing",
    });
    layer.add(annot2, drawing);

    expect(annot2.visible()).toBe(true);
    expect(isUserHidden(annot2)).toBe(false);

    const changed = reapplyHiddenLayers(stage, status);
    expect(changed).toBe(true);

    expect(annot1.visible()).toBe(false);
    expect(isUserHidden(annot1)).toBe(true);
    expect(annot2.visible()).toBe(false);
    expect(isUserHidden(annot2)).toBe(true);
    // User drawing remains visible
    expect(drawing.visible()).toBe(true);
    expect(isUserHidden(drawing)).toBe(false);

    // Calling reapply again when no new nodes exist returns false
    expect(reapplyHiddenLayers(stage, status)).toBe(false);
  });
});

describe("useReapplyHiddenLayers hook", () => {
  it("re-applies hidden layers on canvas redraw when new children appear on main layer", async () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    const mainLayer = new Konva.Layer();
    stage.add(mainLayer);

    const viewer = { stage, layers: { main: mainLayer } };
    const status: CanvasLayerStatus = {
      annotation: false,
      timeseries: true,
      drawing: true,
    };

    const annot1 = new Konva.Rect({
      id: "ann-1-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    mainLayer.add(annot1);
    setLayerVisible(stage, "annotation", false);

    renderHook(() => useReapplyHiddenLayers(viewer, status));

    // A chunk arrives with a new annotation shape
    const annot2 = new Konva.Rect({
      id: "ann-2-shape-file-1",
      name: "drawing",
      parentFileId: "file-1",
    });
    mainLayer.add(annot2);

    expect(isUserHidden(annot2)).toBe(false);

    // Trigger canvas redraw (simulating viewer.addShape chunk draw)
    mainLayer.draw();

    // The redraw hook schedules a microtask to run callback
    await new Promise<void>((resolve) => {
      queueMicrotask(() => resolve());
    });

    expect(isUserHidden(annot2)).toBe(true);
    expect(annot2.visible()).toBe(false);
  });
});
