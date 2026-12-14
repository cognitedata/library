import type { RuleOutput } from "@/Blueprint/typings";
import {
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_HOVER_FILL,
  setDiagramAnnotationSelection,
  syncLinkedShapeLook,
} from "@/Blueprint/utils/annotation-canvas";
import { tsRuleTintOverlayId } from "@/Blueprint/utils/canvas-rule-apply";
import { DIAGRAM_ANNOTATION_SELECTED_ATTR } from "@/ornate/runtime-attrs";
import Konva from "konva";
import { describe, expect, it, vi } from "vitest";
import {
  RULE_OUTPUT_KONVA_ATTR_KEYS,
  VIEWPORT_BUFFER,
  applyRuleOutputToShape,
  collectTimeseriesIdsFromOrnateExport,
  getViewportBounds,
  isShapeInViewport,
  isTimeSeriesTagShape,
  pickRuleOutputKonvaAttrs,
  rectIntersectsViewport,
  shapeNeedsRuleClearReset,
} from "./blueprint-canvas.lib";

describe("pickRuleOutputKonvaAttrs", () => {
  it("copies only allowed Konva attr keys when defined", () => {
    const rule = {
      fill: "red",
      stroke: "blue",
      id: "group-1",
      expression: "x > 1",
      strokeWidth: undefined,
    };
    expect(pickRuleOutputKonvaAttrs(rule)).toEqual({ fill: "red", stroke: "blue" });
  });

  it("exports the full allowed key list", () => {
    expect(RULE_OUTPUT_KONVA_ATTR_KEYS).toContain("fill");
    expect(RULE_OUTPUT_KONVA_ATTR_KEYS).toContain("gradientMax");
  });
});

describe("collectTimeseriesIdsFromOrnateExport", () => {
  it("walks nested children and collects coreTimeseriesExternalId", () => {
    const ids = collectTimeseriesIdsFromOrnateExport([
      {
        attrs: { id: "shape-1", coreTimeseriesExternalId: "ts-1" },
        className: "drawing",
        children: [
          {
            attrs: { id: "shape-2", coreTimeseriesExternalId: "ts-2" },
            className: "drawing",
            children: [],
          },
        ],
      },
      { attrs: { id: "shape-3" }, className: "drawing", children: [] },
    ]);
    expect(ids).toEqual(new Set(["ts-1", "ts-2"]));
  });

  it("returns empty set for undefined export", () => {
    expect(collectTimeseriesIdsFromOrnateExport(undefined).size).toBe(0);
  });
});

describe("viewport helpers", () => {
  it("computes padded viewport bounds from stage transform", () => {
    const stage = {
      scaleX: () => 2,
      x: () => -100,
      y: () => -50,
      width: () => 800,
      height: () => 600,
    } as Konva.Stage;

    const bounds = getViewportBounds(stage);
    expect(bounds.vL).toBe(50 - 400 * VIEWPORT_BUFFER);
    expect(bounds.vT).toBe(25 - 300 * VIEWPORT_BUFFER);
    expect(bounds.vR).toBe(50 + 400 * (1 + VIEWPORT_BUFFER));
    expect(bounds.vB).toBe(25 + 300 * (1 + VIEWPORT_BUFFER));
  });

  it("rectIntersectsViewport detects overlap", () => {
    const bounds = { vL: 0, vT: 0, vR: 100, vB: 100 };
    expect(rectIntersectsViewport(10, 10, 20, 20, bounds)).toBe(true);
    expect(rectIntersectsViewport(200, 200, 10, 10, bounds)).toBe(false);
  });

  it("isShapeInViewport uses client rect relative to layer", () => {
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({ x: 10, y: 10, width: 30, height: 30 });
    layer.add(shape);
    const stage = new Konva.Stage({ container: document.createElement("div") });
    stage.add(layer);

    const bounds = { vL: 0, vT: 0, vR: 200, vB: 200 };
    expect(isShapeInViewport(shape, stage, bounds)).toBe(true);
    expect(isShapeInViewport(shape, stage, { vL: 500, vT: 500, vR: 600, vB: 600 })).toBe(false);
  });
});

describe("isTimeSeriesTagShape", () => {
  it("detects shapes with non-empty coreTimeseriesExternalId", () => {
    const tsShape = new Konva.Rect({ coreTimeseriesExternalId: "ts-1" });
    const assetShape = new Konva.Rect({ coreAssetExternalId: "a-1" });
    expect(isTimeSeriesTagShape(tsShape)).toBe(true);
    expect(isTimeSeriesTagShape(assetShape)).toBe(false);
    expect(isTimeSeriesTagShape(new Konva.Rect({ coreTimeseriesExternalId: "  " }))).toBe(false);
  });
});

describe("applyRuleOutputToShape", () => {
  function shapeHarness(isTs = false): { shape: Konva.Rect; shapeKey: string } {
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "shape-1",
      width: 40,
      height: 40,
      fill: "gray",
      stroke: "black",
      strokeWidth: 2,
      ...(isTs ? { coreTimeseriesExternalId: "ts-1" } : { coreAssetExternalId: "asset-1" }),
    });
    layer.add(shape);
    const stage = new Konva.Stage({ container: document.createElement("div") });
    stage.add(layer);
    return { shape, shapeKey: "shape-1" };
  }

  it("returns layer without mutating when outputs are empty and not forceClear", () => {
    const { shape, shapeKey } = shapeHarness();
    const setAttrsSpy = vi.spyOn(shape, "setAttrs");
    const layer = applyRuleOutputToShape(shape, shapeKey, [], {});
    expect(layer).toBe(shape.getLayer());
    expect(setAttrsSpy).not.toHaveBeenCalled();
  });

  it("clears paints when forceClear with empty outputs", () => {
    const { shape, shapeKey } = shapeHarness();
    applyRuleOutputToShape(shape, shapeKey, [], {});
    shape.setAttrs({ fill: "red" });
    applyRuleOutputToShape(shape, shapeKey, [], {}, { forceClear: true });
    expect(shape.attrs.fill).toBe("gray");
  });

  it("clears rule-painted asset shapes on empty outputs without forceClear", () => {
    const { shape, shapeKey } = shapeHarness();
    const outputs: RuleOutput[] = [{ id: "g1", fill: "rgba(255, 0, 0, 0.5)" }];
    applyRuleOutputToShape(shape, shapeKey, outputs, {});
    expect(String(shape.attrs.fill)).toContain("255");

    applyRuleOutputToShape(shape, shapeKey, [], {});
    expect(shape.attrs.fill).toBe("gray");
  });

  it("gives a selected asset box its selection wash back when the rule paint comes off", () => {
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "box-1",
      width: 40,
      height: 40,
      fill: ANNOTATION_DEFAULT_FILL,
      stroke: "#D46CE3",
      strokeWidth: 3,
      parentFileId: "file-1",
      coreAssetExternalId: "pump-1",
      [DIAGRAM_ANNOTATION_SELECTED_ATTR]: true,
    });
    layer.add(shape);
    const outputs: RuleOutput[] = [{ id: "g1", fill: "rgba(255, 0, 0, 0.5)" }];
    applyRuleOutputToShape(shape, "box-1", outputs, {});
    expect(String(shape.attrs.fill)).toContain("255");

    applyRuleOutputToShape(shape, "box-1", [], {});
    expect(shape.attrs.fill).toBe(ANNOTATION_HOVER_FILL);

    shape.setAttr(DIAGRAM_ANNOTATION_SELECTED_ATTR, undefined);
    applyRuleOutputToShape(shape, "box-1", outputs, {});
    applyRuleOutputToShape(shape, "box-1", [], {});
    expect(shape.attrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
  });

  it("does not apply TS tint from async rule paint (overlay owns value-driven tint)", () => {
    const { shape, shapeKey } = shapeHarness(true);
    const outputs: RuleOutput[] = [{ id: "g1", fill: "rgba(0, 255, 0, 0.6)" }];
    applyRuleOutputToShape(shape, shapeKey, outputs, {});
    expect(shape.getLayer()?.findOne(`#${tsRuleTintOverlayId(shapeKey)}`)).toBeFalsy();
    expect(shape.attrs.fill).toBe("gray");
  });

  it("does not clear TS tint from async empty outputs (overlay owns value-driven tint)", () => {
    const { shape, shapeKey } = shapeHarness(true);
    const layer = shape.getLayer()!;
    const tint = new Konva.Rect({
      id: tsRuleTintOverlayId(shapeKey),
      fill: "green",
      width: 40,
      height: 40,
    });
    layer.add(tint);
    shape.setAttrs({ fill: "transparent" });

    applyRuleOutputToShape(shape, shapeKey, [], {});
    expect(shape.getLayer()?.findOne(`#${tsRuleTintOverlayId(shapeKey)}`)).toBeTruthy();
  });

  it("does not mutate default diagram annotation markers on empty outputs without forceClear", () => {
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "anno-1",
      name: "drawing",
      width: 40,
      height: 40,
      fill: ANNOTATION_DEFAULT_FILL,
      stroke: "#d46ce3",
      coreAssetExternalId: "asset-1",
    });
    layer.add(shape);
    const stage = new Konva.Stage({ container: document.createElement("div") });
    stage.add(layer);

    const setAttrsSpy = vi.spyOn(shape, "setAttrs");
    applyRuleOutputToShape(shape, "anno-1", [], {});
    expect(setAttrsSpy).not.toHaveBeenCalled();
    expect(shape.attrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
  });

  it("shapeNeedsRuleClearReset returns false for default marker fills", () => {
    const shape = new Konva.Rect({ fill: ANNOTATION_HOVER_FILL });
    expect(
      shapeNeedsRuleClearReset(shape, "anno-1", { fill: ANNOTATION_DEFAULT_FILL }, false)
    ).toBe(false);
  });

  it("shapeNeedsRuleClearReset returns true when fill differs from base", () => {
    const shape = new Konva.Rect({ fill: "red" });
    expect(shapeNeedsRuleClearReset(shape, "shape-1", { fill: "gray" }, false)).toBe(true);
  });

  it("applies active rule fill for asset shapes", () => {
    const { shape, shapeKey } = shapeHarness();
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "rgba(255, 0, 0, 0.5)", stroke: "rgba(255,255,255, 0.8)", strokeWidth: 12 },
    ];
    applyRuleOutputToShape(shape, shapeKey, outputs, {});
    expect(shape.attrs.fill).toBeDefined();
    expect(shape.attrs.stroke).toBe("transparent");
  });

  it("applies Metallurgy-style red fill when materialGroup rule fires", () => {
    const { shape, shapeKey } = shapeHarness();
    const outputs: RuleOutput[] = [
      {
        id: "metallurgy",
        fill: "rgba(239, 68, 68, 0.5)",
        expression: "materialGroup == Carbon Steel",
      },
    ];
    applyRuleOutputToShape(shape, shapeKey, outputs, {});
    expect(String(shape.attrs.fill)).toContain("239");
  });

  it("paints active fill when merged group output still carries a sibling rule error", () => {
    const { shape, shapeKey } = shapeHarness();
    const outputs: RuleOutput[] = [
      {
        id: "metallurgy",
        fill: "rgba(239, 68, 68, 0.5)",
        error: "Missing bindings: gasket - Add property bindings in rule configuration",
        expression: "materialGroup == Carbon Steel",
      },
    ];
    applyRuleOutputToShape(shape, shapeKey, outputs, {});
    expect(String(shape.attrs.fill)).toContain("239");
  });

  it("skips async rule paint for timeseries shapes", () => {
    const { shape, shapeKey } = shapeHarness(true);
    shape.opacity(0.5);
    const outputs: RuleOutput[] = [{ id: "g1", fill: "rgba(0, 255, 0, 0.6)" }];
    applyRuleOutputToShape(shape, shapeKey, outputs, {});
    expect(shape.opacity()).toBe(1);
    expect(shape.attrs.fill).toBe("gray");
  });

  it("skips outputs with errors or inactive fills", () => {
    const { shape, shapeKey } = shapeHarness();
    const outputs: RuleOutput[] = [
      { id: "g1", error: "failed" },
      { id: "g2", fill: "transparent" },
    ];
    applyRuleOutputToShape(shape, shapeKey, outputs, {}, { forceClear: true });
    expect(shape.attrs.fill).toBe("gray");
  });

  it("skips TS multi-fire async paint (overlay owns tint)", () => {
    const { shape, shapeKey } = shapeHarness(true);
    const outputs: RuleOutput[] = [
      { id: "g-red", fill: "#ef4444" },
      { id: "g-green", fill: "#22c55e" },
    ];
    applyRuleOutputToShape(
      shape,
      shapeKey,
      outputs,
      {},
      {
        pickTsPaintOutput: () => outputs[1],
      }
    );
    expect(shape.getLayer()?.findOne(`#${tsRuleTintOverlayId(shapeKey)}`)).toBeFalsy();
  });

  it("uses pickPaintOutput for non-TS multi-fire instead of severity-only", () => {
    const { shape, shapeKey } = shapeHarness(false);
    const outputs: RuleOutput[] = [
      { id: "g-red", fill: "#ef4444" },
      { id: "g-green", fill: "#22c55e" },
    ];
    applyRuleOutputToShape(
      shape,
      shapeKey,
      outputs,
      {},
      {
        pickPaintOutput: () => outputs[1],
      }
    );
    expect(String(shape.attrs.fill)).toContain("34");
    expect(String(shape.attrs.fill)).not.toContain("239");
  });
});

describe("a shape linked while selected, painted by a rule, then left alone", () => {
  const output = (fill: string): RuleOutput[] => [{ id: "g1", fill } as RuleOutput];

  function selectedLinkedShape() {
    const stage = new Konva.Stage({ container: document.createElement("div") });
    const layer = new Konva.Layer();
    const shape = new Konva.Rect({
      id: "drawn-1",
      name: "drawing",
      type: "RECT",
      width: 40,
      height: 40,
      fill: "transparent",
      stroke: "black",
      strokeWidth: 2,
      coreAssetExternalId: "asset-1",
    });
    layer.add(shape);
    stage.add(layer);
    syncLinkedShapeLook(shape);
    // Selected before the link took effect: the selection wash is on the fill.
    setDiagramAnnotationSelection(stage, [shape]);
    expect(shape.getAttr("fill")).toBe(ANNOTATION_HOVER_FILL);
    return { stage, shape };
  }

  it("never saves the selection wash as the fill to go back to", () => {
    const { stage, shape } = selectedLinkedShape();

    applyRuleOutputToShape(shape, "drawn-1", output("#ef4444"), {});
    expect((shape.attrs._originalAttrs as { fill?: unknown }).fill).not.toBe(ANNOTATION_HOVER_FILL);

    // Deselected while painted: nothing clears the wash later, so the restore point must be clean.
    setDiagramAnnotationSelection(stage, []);
    applyRuleOutputToShape(shape, "drawn-1", [], {}, { forceClear: true });
    expect(shape.getAttr("fill")).not.toBe(ANNOTATION_HOVER_FILL);
  });

  it("leaves no wash when the rule stops firing and the shape is deselected", () => {
    const { stage, shape } = selectedLinkedShape();

    applyRuleOutputToShape(shape, "drawn-1", output("#ef4444"), {});
    applyRuleOutputToShape(shape, "drawn-1", [], {}, { forceClear: true });
    setDiagramAnnotationSelection(stage, []);
    expect(shape.getAttr("fill")).not.toBe(ANNOTATION_HOVER_FILL);
  });
});
