import type { RuleOutput } from "@/Blueprint/typings";
import {
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_HOVER_FILL,
  setDiagramAnnotationSelection,
  syncLinkedShapeLook,
} from "@/Blueprint/utils/annotation-canvas";
import { tsRuleTintOverlayId } from "@/Blueprint/utils/canvas-rule-apply";
import Konva from "konva";
import { describe, expect, it } from "vitest";
import {
  applyRuleOutputToShape,
  collectTimeseriesIdsFromOrnateExport,
  pickRuleOutputKonvaAttrs,
} from "./blueprint-canvas.lib";

describe("blueprint-canvas.lib", () => {
  it("pickRuleOutputKonvaAttrs copies only allowed defined keys", () => {
    expect(
      pickRuleOutputKonvaAttrs({ fill: "red", stroke: "blue", id: "g1", strokeWidth: undefined })
    ).toEqual({ fill: "red", stroke: "blue" });
  });

  it("collectTimeseriesIdsFromOrnateExport walks nested children", () => {
    const ids = collectTimeseriesIdsFromOrnateExport([
      {
        attrs: { id: "s1", coreTimeseriesExternalId: "ts-1" },
        className: "drawing",
        children: [
          {
            attrs: { id: "s2", coreTimeseriesExternalId: "ts-2" },
            className: "drawing",
            children: [],
          },
        ],
      },
    ]);
    expect(ids).toEqual(new Set(["ts-1", "ts-2"]));
  });

  it("applyRuleOutputToShape paints and clears asset shapes", () => {
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "shape-1",
      width: 40,
      height: 40,
      fill: "gray",
      stroke: "black",
      coreAssetExternalId: "asset-1",
    });
    layer.add(shape);
    const stage = new Konva.Stage({ container: document.createElement("div") });
    stage.add(layer);

    const outputs: RuleOutput[] = [{ id: "g1", fill: "rgba(255, 0, 0, 0.5)" }];
    applyRuleOutputToShape(shape, "shape-1", outputs, {});
    expect(String(shape.attrs.fill)).toContain("255");

    applyRuleOutputToShape(shape, "shape-1", [], {});
    expect(shape.attrs.fill).toBe("gray");
  });

  it("does not apply TS tint from async rule paint", () => {
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({ id: "s1", fill: "gray", coreTimeseriesExternalId: "ts-1" });
    layer.add(shape);
    applyRuleOutputToShape(shape, "s1", [{ id: "g1", fill: "rgba(0, 255, 0, 0.6)" }], {});
    expect(layer.findOne(`#${tsRuleTintOverlayId("s1")}`)).toBeFalsy();
    expect(shape.attrs.fill).toBe("gray");
  });

  it("never saves selection wash as restore fill on selected linked shape", () => {
    const stage = new Konva.Stage({ container: document.createElement("div") });
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "drawn-1",
      name: "drawing",
      type: "RECT",
      fill: ANNOTATION_DEFAULT_FILL,
      coreAssetExternalId: "asset-1",
    });
    layer.add(shape);
    stage.add(layer);
    syncLinkedShapeLook(shape);
    setDiagramAnnotationSelection(stage, [shape]);
    expect(shape.getAttr("fill")).toBe(ANNOTATION_HOVER_FILL);

    applyRuleOutputToShape(shape, "drawn-1", [{ id: "g1", fill: "#ef4444" } as RuleOutput], {});
    setDiagramAnnotationSelection(stage, []);
    applyRuleOutputToShape(shape, "drawn-1", [], {}, { forceClear: true });
    expect(shape.getAttr("fill")).not.toBe(ANNOTATION_HOVER_FILL);
  });
});
