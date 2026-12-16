import { syncLinkedShapeLook } from "@/Blueprint/utils/annotation-canvas";
/**
 * REGRESSION: a shape linked to a time series shows no dark outline while its rule tint is on.
 *
 * History: the linked look gives such shapes a navy outline; the rule tint is a sibling rect on top
 * of the base shape, so the navy outline stayed visible around the colour.
 *
 * LOCK: while a tint shows, the base shape draws no outline; when the rule turns off, or the shape
 * is unlinked, the outline is exactly what it was. A save never writes the hidden outline.
 */
import { TIME_SERIES_CHIP_COLOR } from "@/Blueprint/utils/annotation-targets";
import {
  paintTsShapeUnderRuleTint,
  syncTsRuleTintOverlay,
  tsRuleTintOverlayId,
} from "@/Blueprint/utils/canvas-rule-apply";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { attrsWithoutLook } from "@/ornate/utils/shape-look";
import Konva from "konva";
import { describe, expect, it } from "vitest";

/** What the overlay does for a shape each time it syncs. */
function paintTint(shape: Konva.Shape, key: string, ruleFill: string | undefined) {
  syncTsRuleTintOverlay(shape, key, ruleFill);
  paintTsShapeUnderRuleTint(shape, ruleFill !== undefined);
}

const TARGET = { kind: "timeseries", externalId: "LI-100", name: "Level LI-100" } as const;

function linkedOnLayer(node: Konva.Shape): Konva.Layer {
  const stage = new Konva.Stage({
    container: document.createElement("div"),
    width: 400,
    height: 300,
  });
  const layer = new Konva.Layer();
  stage.add(layer);
  layer.add(node);
  linkShapes([node], TARGET, { ruleGroups: [] });
  syncLinkedShapeLook(node);
  return layer;
}

describe("outline of a shape linked to a time series", () => {
  it("is hidden under a rule tint and comes back exactly when the rule turns off", () => {
    const rect = new Konva.Rect({
      id: "r1",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
      x: 10,
      y: 10,
      width: 80,
      height: 40,
      stroke: "#336699",
      strokeWidth: 2,
    });
    const layer = linkedOnLayer(rect);
    expect(rect.attrs.stroke).toBe(TIME_SERIES_CHIP_COLOR);

    paintTint(rect, "r1", "rgba(0, 200, 0, 0.5)");
    expect(layer.findOne(`#${tsRuleTintOverlayId("r1")}`)).toBeTruthy();
    expect(rect.attrs.stroke).toBe("transparent");
    expect(rect.attrs.fill).toBe("transparent");
    // The save still writes the style the user saved.
    expect(attrsWithoutLook(rect.attrs).stroke).toBe("#336699");
    expect(attrsWithoutLook(rect.attrs)._tsTintHiddenStroke).toBeUndefined();

    paintTint(rect, "r1", undefined);
    expect(layer.findOne(`#${tsRuleTintOverlayId("r1")}`)).toBeFalsy();
    expect(rect.attrs.stroke).toBe(TIME_SERIES_CHIP_COLOR);
    expect(attrsWithoutLook(rect.attrs).stroke).toBe("#336699");
  });

  it("keeps showing no outline while the tint changes colour", () => {
    const rect = new Konva.Rect({ id: "r2", type: "RECT", name: "drawing", userGenerated: true });
    linkedOnLayer(rect);
    paintTint(rect, "r2", "rgba(0, 200, 0, 0.5)");
    paintTint(rect, "r2", "rgba(220, 0, 0, 0.5)");
    expect(rect.attrs.stroke).toBe("transparent");
    paintTint(rect, "r2", undefined);
    expect(rect.attrs.stroke).toBe(TIME_SERIES_CHIP_COLOR);
  });

  it("gives the saved outline back when the shape is unlinked under a tint", () => {
    const rect = new Konva.Rect({
      id: "r3",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
      stroke: "#336699",
    });
    linkedOnLayer(rect);
    paintTint(rect, "r3", "rgba(0, 200, 0, 0.5)");
    unlinkShapes([rect], { ruleGroups: [] });
    expect(rect.attrs.stroke).toBe("#336699");
    expect(rect.attrs._tsTintHiddenStroke).toBeUndefined();
  });

  it("handles a line, whose tint is its own stroke on a sibling line", () => {
    const line = new Konva.Line({
      id: "l1",
      type: "LINE",
      name: "drawing",
      userGenerated: true,
      points: [0, 0, 100, 0],
      stroke: "#336699",
      strokeWidth: 3,
    });
    const layer = linkedOnLayer(line);
    paintTint(line, "l1", "rgb(0, 200, 0)");
    const tint = layer.findOne(`#${tsRuleTintOverlayId("l1")}`) as Konva.Line;
    expect(tint.stroke()).toBeTruthy();
    expect(line.attrs.stroke).toBe("transparent");
    paintTint(line, "l1", undefined);
    expect(line.attrs.stroke).toBe(TIME_SERIES_CHIP_COLOR);
    expect(attrsWithoutLook(line.attrs).stroke).toBe("#336699");
  });
});
