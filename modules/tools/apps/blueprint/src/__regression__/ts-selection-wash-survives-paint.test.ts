/**
 * REGRESSION: a selected rectangle linked to a time series loses its selection wash when a paint
 * pass runs while it is selected (e.g. the rule pass right after a blueprint opens), so one of two
 * selected linked rectangles is filled and the other is not.
 *
 * LOCK: a paint pass with no rule tint keeps the wash on a selected shape and gives the shape's own
 * fill back once it is deselected; the restore fill never becomes the wash.
 */
import {
  setDiagramAnnotationSelection,
  syncLinkedShapeLook,
} from "@/Blueprint/utils/annotation-canvas";
import { TIME_SERIES_HOVER_FILL } from "@/Blueprint/utils/annotation-targets";
import { paintTsShapeUnderRuleTint } from "@/Blueprint/utils/canvas-rule-apply";
import { linkShapes } from "@/Blueprint/utils/shape-links";
import Konva from "konva";
import { describe, expect, it } from "vitest";

const TARGET = { kind: "timeseries", externalId: "LI-100", name: "Level LI-100" } as const;

function linkedRect(): { stage: Konva.Stage; rect: Konva.Rect } {
  const stage = new Konva.Stage({
    container: document.createElement("div"),
    width: 400,
    height: 300,
  });
  const layer = new Konva.Layer();
  stage.add(layer);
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
  layer.add(rect);
  linkShapes([rect], TARGET, { ruleGroups: [] });
  syncLinkedShapeLook(rect);
  return { stage, rect };
}

describe("selection wash on a time series rectangle", () => {
  it("survives a paint pass while selected and clears on deselect", () => {
    const { stage, rect } = linkedRect();
    paintTsShapeUnderRuleTint(rect, false);
    const ownFill = rect.attrs.fill;

    setDiagramAnnotationSelection(stage, [rect]);
    expect(rect.attrs.fill).toBe(TIME_SERIES_HOVER_FILL);

    paintTsShapeUnderRuleTint(rect, false);
    expect(rect.attrs.fill).toBe(TIME_SERIES_HOVER_FILL);
    expect((rect.attrs._originalAttrs as { fill?: unknown }).fill).not.toBe(TIME_SERIES_HOVER_FILL);

    setDiagramAnnotationSelection(stage, []);
    expect(rect.attrs.fill).toBe(ownFill);
  });

  it("comes back when a later selection update finds it lost", () => {
    const { stage, rect } = linkedRect();
    setDiagramAnnotationSelection(stage, [rect]);
    rect.setAttr("fill", "transparent");
    setDiagramAnnotationSelection(stage, [rect]);
    expect(rect.attrs.fill).toBe(TIME_SERIES_HOVER_FILL);
  });
});
