import Konva from "konva";
import { describe, expect, it, vi } from "vitest";
import {
  applyRelationFillForCanvas,
  applyRuleFillForCanvas,
  applyRuleFillKonvaAttrs,
  applyTsRuleTintKonvaAttrs,
  canvasKonvaPaintRulesForShape,
  repositionTsRuleTintOverlay,
  syncTsRuleTintOverlay,
  tsRuleTintOverlayId,
} from "./canvas-rule-apply";

describe("canvasKonvaPaintRulesForShape", () => {
  it("keeps fill on diagram-linked asset annotation rects (non-relation rules)", () => {
    const annotationShape = {
      attrs: { parentFileId: "file-1", coreAssetExternalId: "asset-1" },
    } as never;

    const rules = [{ fill: "rgba(255, 0, 0, 0.4)", stroke: "#22c55e", strokeWidth: 3 }];
    const canvasRules = canvasKonvaPaintRulesForShape(annotationShape, rules);
    const merged = Object.assign({}, ...canvasRules);

    expect(merged.fill).toBe("rgba(255, 0, 0, 0.4)");
    expect(merged.stroke).toBe("#22c55e");
    expect(merged.strokeWidth).toBe(3);
  });
});

describe("applyRuleFillForCanvas", () => {
  it("passes through null/undefined fills", () => {
    expect(applyRuleFillForCanvas(undefined)).toBeUndefined();
    expect(applyRuleFillForCanvas("")).toBe("");
    expect(applyRuleFillForCanvas("transparent")).toBe("transparent");
  });

  it("keeps non-preset opaque colors unchanged (hsl)", () => {
    const result = applyRuleFillForCanvas("hsl(120, 100%, 50%)");
    expect(result).toBeTruthy();
  });

  it("preserves user-configured rgba alpha on canvas apply", () => {
    expect(applyRuleFillForCanvas("rgba(34, 197, 94, 0.25)")).toBe("rgba(34, 197, 94, 0.25)");
  });

  it("applies default alpha to opaque hex presets", () => {
    expect(applyRuleFillForCanvas("#22c55e")).toBe("rgba(34, 197, 94, 0.25)");
  });

  it("does not canonicalize neon green on asset canvas apply", () => {
    expect(applyRuleFillForCanvas("rgba(0, 255, 0, 0.25)")).toBe("rgba(0, 255, 0, 0.25)");
  });

  it("preserves configured alpha for timeseries rule fills (not opaque rgb)", () => {
    expect(applyRuleFillForCanvas("rgba(255, 0, 0, 0.25)")).toBe("rgba(255, 0, 0, 0.25)");
  });

  it("applies default alpha to fully opaque rgba presets", () => {
    expect(applyRuleFillForCanvas("rgba(239, 68, 68, 1)")).toBe("rgba(239, 68, 68, 0.25)");
  });
});

describe("applyRelationFillForCanvas", () => {
  it("passes through null/empty/transparent fills", () => {
    expect(applyRelationFillForCanvas(undefined)).toBeUndefined();
    expect(applyRelationFillForCanvas("")).toBe("");
    expect(applyRelationFillForCanvas("transparent")).toBe("transparent");
  });

  it("keeps non-preset opaque relation fills with their alpha", () => {
    const result = applyRelationFillForCanvas("hsl(120, 100%, 50%)");
    expect(result).toBeTruthy();
  });

  it("canonicalizes neon green and applies relation default alpha", () => {
    expect(applyRelationFillForCanvas("rgba(0, 255, 0, 0.25)")).toBe("rgba(34, 197, 94, 0.65)");
  });

  it("applies relation default alpha to opaque hex presets", () => {
    expect(applyRelationFillForCanvas("#22c55e")).toBe("rgba(34, 197, 94, 0.65)");
  });

  it("upgrades legacy scalar default alpha to relation default", () => {
    expect(applyRelationFillForCanvas("rgba(34, 197, 94, 0.25)")).toBe("rgba(34, 197, 94, 0.65)");
  });

  it("preserves user-configured non-default alpha", () => {
    expect(applyRelationFillForCanvas("rgba(34, 197, 94, 0.15)")).toBe("rgba(34, 197, 94, 0.15)");
  });
});

describe("applyRuleFillKonvaAttrs", () => {
  it("decomposes rgba fill into rgb fill + opacity for TS Konva rects", () => {
    expect(applyRuleFillKonvaAttrs("rgba(24, 175, 142, 0.25)", { decomposeAlpha: true })).toEqual({
      fill: "rgb(24, 175, 142)",
      opacity: 0.25,
    });
  });

  it("keeps rgba string when decomposeAlpha is false", () => {
    expect(applyRuleFillKonvaAttrs("rgba(24, 175, 142, 0.25)")).toEqual({
      fill: "rgba(24, 175, 142, 0.25)",
    });
  });
});

describe("applyTsRuleTintKonvaAttrs", () => {
  it("preserves configured rgba alpha on in-range green fills", () => {
    expect(applyTsRuleTintKonvaAttrs("rgba(24,175,142,0.95)")).toEqual({
      fill: "rgb(24, 175, 142)",
      opacity: 0.95,
    });
  });

  it("bumps legacy opaque rgb breach fills to band alpha (not 0.25)", () => {
    expect(applyTsRuleTintKonvaAttrs("rgb(213,26,70)")).toEqual({
      fill: "rgb(239, 68, 68)",
      opacity: 0.95,
    });
  });

  it("bumps pre-normalized AI/scalar default alpha to band alpha on TS tint", () => {
    expect(applyTsRuleTintKonvaAttrs("rgba(0, 255, 0, 0.25)")).toEqual({
      fill: "rgb(34, 197, 94)",
      opacity: 0.95,
    });
  });

  it("preserves user-configured non-default alpha below band default", () => {
    expect(applyTsRuleTintKonvaAttrs("rgba(34, 197, 94, 0.15)")).toEqual({
      fill: "rgb(34, 197, 94)",
      opacity: 0.15,
    });
  });
});

describe("repositionTsRuleTintOverlay", () => {
  it("returns false when shape has no layer", () => {
    const shape = new Konva.Rect({ id: "no-layer", width: 10, height: 10 });
    vi.spyOn(shape, "getLayer").mockReturnValue(null as never);
    expect(repositionTsRuleTintOverlay(shape, "no-layer")).toBe(false);
  });

  it("returns false when tint overlay id does not exist on layer", () => {
    const layer = {
      findOne: () => null,
      batchDraw: () => undefined,
    } as unknown as Konva.Layer;
    const shape = new Konva.Rect({ id: "shape-no-tint", width: 10, height: 10 });
    vi.spyOn(shape, "getLayer").mockReturnValue(layer);
    expect(repositionTsRuleTintOverlay(shape, "shape-no-tint")).toBe(false);
  });
});

describe("ts rule tint overlay", () => {
  it("creates, updates, and destroys tint overlay siblings", () => {
    const tintStore = new Map<string, Konva.Rect>();
    const layer = {
      add: (node: Konva.Node) => {
        const id = node.id();
        if (!id) return;
        vi.spyOn(node, "destroy").mockImplementation(function (this: Konva.Node) {
          tintStore.delete(id);
          return this;
        });
        tintStore.set(id, node as Konva.Rect);
      },
      findOne: (selector: string) => tintStore.get(selector.replace("#", "")),
      batchDraw: () => undefined,
    } as unknown as Konva.Layer;

    const shape = new Konva.Rect({
      id: "ts-shape",
      width: 40,
      height: 20,
      fill: "#000",
      x: 0,
      y: 0,
    });
    vi.spyOn(shape, "getLayer").mockReturnValue(layer);
    vi.spyOn(shape, "getClientRect").mockReturnValue({
      x: 0,
      y: 0,
      width: 40,
      height: 20,
    } as never);

    const synced = syncTsRuleTintOverlay(shape, "ts-shape", "#22c55e");
    expect(synced).toBe(layer);
    const tintId = tsRuleTintOverlayId("ts-shape");
    expect(layer.findOne(`#${tintId}`)).toBeTruthy();

    shape.x(10);
    expect(repositionTsRuleTintOverlay(shape, "ts-shape")).toBe(true);

    syncTsRuleTintOverlay(shape, "ts-shape", undefined);
    expect(layer.findOne(`#${tintId}`)).toBeFalsy();
  });
});
