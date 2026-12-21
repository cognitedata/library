import Konva from "konva";
import { beforeEach, describe, expect, it } from "vitest";

import { isUserHidden } from "@/ornate/visibility";
import {
  ALL_LAYERS_VISIBLE,
  getLayerNodes,
  isDiagramAnnotation,
  isTimeseriesDrawing,
  reapplyHiddenLayers,
  setLayerVisible,
} from "./layers";

describe("layers", () => {
  let stage: Konva.Stage;
  let layer: Konva.Layer;

  beforeEach(() => {
    stage = new Konva.Stage({ container: document.createElement("div"), width: 800, height: 600 });
    layer = new Konva.Layer();
    stage.add(layer);
  });

  it("classifies annotations, drawings, and timeseries nodes into distinct layers", () => {
    const annot = new Konva.Rect({ id: "ann-1", name: "drawing", parentFileId: "file-1" });
    const userRect = new Konva.Rect({ id: "user-1", name: "drawing", groupId: "file-1" });
    const tsBox = new Konva.Rect({
      id: "ts-1",
      name: "drawing",
      coreTimeseriesExternalId: "ts-101",
    });
    const tsDeco = new Konva.Text({ id: "ts-deco", decorationOf: "ts-1", text: "42 C" });
    layer.add(annot, userRect, tsBox, tsDeco);

    expect(isDiagramAnnotation(annot)).toBe(true);
    expect(isTimeseriesDrawing(tsBox)).toBe(true);
    expect(getLayerNodes(stage, "annotation")).toEqual([annot]);
    expect(getLayerNodes(stage, "drawing")).toEqual([userRect]);
    expect(getLayerNodes(stage, "timeseries")).toEqual([tsBox, tsDeco]);
  });

  it("setLayerVisible toggles visibility without affecting other layers", () => {
    const annot = new Konva.Rect({ id: "ann-1", name: "drawing", parentFileId: "file-1" });
    const drawing = new Konva.Rect({ id: "user-1", name: "drawing" });
    const tsBox = new Konva.Rect({ id: "ts-1", name: "drawing", coreTimeseriesExternalId: "ts-1" });
    layer.add(annot, drawing, tsBox);

    setLayerVisible(stage, "annotation", false);
    expect(isUserHidden(annot)).toBe(true);
    expect(isUserHidden(drawing)).toBe(false);
    expect(isUserHidden(tsBox)).toBe(false);

    setLayerVisible(stage, "annotation", true);
    expect(isUserHidden(annot)).toBe(false);
  });

  it("reapplyHiddenLayers hides newly arrived annotation nodes when annotation layer is hidden", () => {
    const annot1 = new Konva.Rect({ id: "ann-1", name: "drawing", parentFileId: "file-1" });
    layer.add(annot1);
    const status = { ...ALL_LAYERS_VISIBLE, annotation: false };
    setLayerVisible(stage, "annotation", false);

    const annot2 = new Konva.Rect({ id: "ann-2", name: "drawing", parentFileId: "file-1" });
    layer.add(annot2);
    expect(reapplyHiddenLayers(stage, status)).toBe(true);
    expect(isUserHidden(annot2)).toBe(true);
    expect(reapplyHiddenLayers(stage, status)).toBe(false);
  });
});
