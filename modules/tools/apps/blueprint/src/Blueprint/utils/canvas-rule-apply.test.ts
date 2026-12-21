import { describe, expect, it } from "vitest";
import {
  applyRelationFillForCanvas,
  applyRuleFillForCanvas,
  applyRuleFillKonvaAttrs,
  applyTsRuleTintKonvaAttrs,
  canvasKonvaPaintRulesForShape,
} from "./canvas-rule-apply";

describe("canvas-rule-apply", () => {
  it("keeps fill and stroke on diagram-linked asset annotation rects", () => {
    const annotationShape = {
      attrs: { parentFileId: "file-1", coreAssetExternalId: "asset-1" },
    } as never;
    const merged = Object.assign(
      {},
      ...canvasKonvaPaintRulesForShape(annotationShape, [
        { fill: "rgba(255, 0, 0, 0.4)", stroke: "#22c55e", strokeWidth: 3 },
      ])
    );
    expect(merged).toMatchObject({
      fill: "rgba(255, 0, 0, 0.4)",
      stroke: "#22c55e",
      strokeWidth: 3,
    });
  });

  it("normalizes rule and relation fills for canvas", () => {
    expect(applyRuleFillForCanvas(undefined)).toBeUndefined();
    expect(applyRuleFillForCanvas("#22c55e")).toBe("rgba(34, 197, 94, 0.25)");
    expect(applyRuleFillForCanvas("rgba(34, 197, 94, 0.25)")).toBe("rgba(34, 197, 94, 0.25)");
    expect(applyRelationFillForCanvas("#22c55e")).toBe("rgba(34, 197, 94, 0.65)");
    expect(applyRelationFillForCanvas("rgba(34, 197, 94, 0.15)")).toBe("rgba(34, 197, 94, 0.15)");
  });

  it("decomposes rgba fill for Konva attrs and TS tint", () => {
    expect(applyRuleFillKonvaAttrs("rgba(24, 175, 142, 0.25)", { decomposeAlpha: true })).toEqual({
      fill: "rgb(24, 175, 142)",
      opacity: 0.25,
    });
    expect(applyTsRuleTintKonvaAttrs("rgba(24,175,142,0.95)")).toEqual({
      fill: "rgb(24, 175, 142)",
      opacity: 0.95,
    });
  });
});
