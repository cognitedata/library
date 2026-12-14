/**
 * REGRESSION: a drawing linked to an asset is an annotation, colored exactly like a diagram box.
 *
 * History: "Assign shape to asset" only wrote the asset attrs. The shape never got the rule groups
 * diagram boxes get, toggles and filtered evaluation skipped it and badges only targeted boxes, so
 * linked shapes never colored. A look ("linked look") is shown on top of the saved style.
 *
 * LOCK: one predicate (`isAssetAnnotationTarget`) and one resolver
 * (`resolveAssetAnnotationRuleGroupIds`) serve boxes and linked drawings; the look is never saved;
 * diagram boxes save byte-for-byte what they saved before.
 */
import Konva from "konva";
import { describe, expect, it } from "vitest";

import { applyRuleOutputToShape } from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
  configureDefaultDiagramAnnotationMarker,
  stampAnnotationLinkAttrs,
} from "@/Blueprint/utils/annotation-canvas";
import { resolveAssetAnnotationRuleGroupIds } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import type { OrnateFileAnnotation } from "@/ornate";
import { Rect } from "@/ornate/shapes";
import { makeRuleGroup } from "@/test-utils/factories";

const ruleGroups = [
  makeRuleGroup({ id: "rg-sheet", tags: [] }),
  makeRuleGroup({ id: "rg-pump", tags: ["pump-1"] }),
  makeRuleGroup({ id: "rg-other", tags: ["pump-2"] }),
];

const blueprint = (
  shapeRuleGroups: Record<string, string[]> = {}
): Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles" | "shapeRuleGroups"> => ({
  ruleGroups,
  ruleBundles: [],
  shapeRuleGroups,
});

const pumpLink = { kind: "asset" as const, externalId: "pump-1", space: "sp", name: "Pump 1" };

/** A diagram annotation box the way document hydration builds it (`onAnnotationsLoad`). */
function diagramBox(id = "ann-1-shape-file-1") {
  const annotation: OrnateFileAnnotation = {
    id: "ann-1",
    resourceType: "asset",
    x: 0,
    y: 0,
    width: 40,
    height: 20,
    metadata: { assetExternalId: "pump-1", assetSpace: "sp", text: "Pump 1" },
  };
  const box = new Rect({
    id,
    x: 10,
    y: 10,
    width: 40,
    height: 20,
    fill: ANNOTATION_DEFAULT_FILL,
    stroke: ANNOTATION_DEFAULT_STROKE,
    strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
    cornerRadius: ANNOTATION_DEFAULT_CORNER_RADIUS,
    userGenerated: true,
    name: "drawing",
  }).shape;
  stampAnnotationLinkAttrs(box, annotation);
  box.setAttr("parentFileId", "file-1");
  box.setAttr("pageNumber", 1);
  configureDefaultDiagramAnnotationMarker(box, undefined, annotation);
  return box;
}

const drawnRect = (id = "drawn-1") =>
  new Rect({
    id,
    x: 60,
    y: 10,
    width: 40,
    height: 20,
    fill: "rgba(247, 196, 49, 0.5)",
    stroke: "black",
    strokeWidth: 8,
    userGenerated: true,
    name: "drawing",
  }).shape;

const drawnLine = (id = "line-1") =>
  new Konva.Line({
    id,
    type: "LINE",
    name: "drawing",
    userGenerated: true,
    points: [0, 0, 50, 20],
    stroke: "rgba(0, 0, 0, 1)",
    strokeWidth: 8,
  });

/** What the shape shows (Konva getters resolve defaults, e.g. an unset opacity is 1). */
const paintOf = (node: Konva.Node) => {
  const shape = node as Konva.Rect;
  return {
    fill: shape.fill(),
    stroke: shape.stroke(),
    strokeWidth: shape.strokeWidth(),
    cornerRadius: shape.cornerRadius(),
    strokeScaleEnabled: shape.strokeScaleEnabled(),
    opacity: shape.opacity(),
    dash: shape.dash(),
  };
};

const firing: RuleOutput[] = [{ id: "rg-pump", fill: "rgba(239, 68, 68, 0.5)" }];
const firingWithOutline: RuleOutput[] = [
  { id: "rg-pump", fill: "#ef4444", stroke: "#b91c1c", strokeWidth: 4 },
];

describe("linking a drawing to an asset", () => {
  it("gives it the rule groups of a diagram box on its sheet plus its asset's groups", () => {
    const rect = drawnRect();
    const next = linkShapes([rect], pumpLink, blueprint());
    expect(next).toEqual({ "drawn-1": ["rg-sheet", "rg-pump"] });
    expect(next["drawn-1"]).toEqual(resolveAssetAnnotationRuleGroupIds(blueprint(), "pump-1"));
  });

  it("looks exactly like a default diagram box", () => {
    const box = diagramBox();
    const rect = drawnRect();
    linkShapes([rect], pumpLink, blueprint());
    expect(paintOf(rect)).toEqual(paintOf(box));
    expect(typeof rect.attrs.hitFunc).toBe("function");
  });

  it.each([
    ["a rule fill", firing],
    ["a rule fill and outline", firingWithOutline],
  ])("is colored by %s exactly like a diagram box, and cleared like one", (_label, outputs) => {
    const box = diagramBox();
    const rect = drawnRect();
    linkShapes([rect], pumpLink, blueprint());

    applyRuleOutputToShape(box, box.id(), outputs, {});
    applyRuleOutputToShape(rect, rect.id(), outputs, {});
    expect(paintOf(rect)).toEqual(paintOf(box));
    expect(rect.attrs.fill).not.toBe(ANNOTATION_DEFAULT_FILL);

    applyRuleOutputToShape(box, box.id(), [], {}, { forceClear: true });
    applyRuleOutputToShape(rect, rect.id(), [], {}, { forceClear: true });
    expect(paintOf(rect)).toEqual(paintOf(box));
    expect(rect.attrs.stroke).toBe(ANNOTATION_DEFAULT_STROKE);
  });

  it("is painted on top of its look, not of a style it was given before the link", () => {
    const rect = drawnRect();
    linkShapes([rect], pumpLink, blueprint());
    const savedStyles = { "drawn-1": { fill: "yellow", stroke: "black" } };

    applyRuleOutputToShape(rect, rect.id(), firing, savedStyles);
    expect(rect.attrs.stroke).toBe(ANNOTATION_DEFAULT_STROKE);
    applyRuleOutputToShape(rect, rect.id(), [], savedStyles);
    expect(rect.attrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
    expect(rect.attrs.stroke).toBe(ANNOTATION_DEFAULT_STROKE);
  });

  it("colors a line's stroke (it has no inside) and clears it back to the look", () => {
    const line = drawnLine();
    linkShapes([line], pumpLink, blueprint());
    expect(line.attrs).toMatchObject({ stroke: ANNOTATION_DEFAULT_STROKE, strokeWidth: 3 });
    expect(line.attrs.fill).toBeUndefined();

    applyRuleOutputToShape(line, line.id(), firing, {});
    expect(line.attrs.stroke).toBe("rgb(239, 68, 68)");
    expect(line.attrs.fill).toBeUndefined();

    applyRuleOutputToShape(line, line.id(), [], {});
    expect(line.attrs.stroke).toBe(ANNOTATION_DEFAULT_STROKE);
  });

  it("keeps a line's look when the rule has no color", () => {
    const line = drawnLine();
    linkShapes([line], pumpLink, blueprint());
    applyRuleOutputToShape(line, line.id(), [{ id: "rg-pump", fill: "transparent" }], {});
    expect(line.attrs.stroke).toBe(ANNOTATION_DEFAULT_STROKE);
  });

  it("unlinking restores the saved style and drops the groups the link gave it", () => {
    const rect = drawnRect();
    const line = drawnLine();
    const before = [{ ...rect.attrs }, { ...line.attrs }];
    // A linked shape's groups are derived from scope, so the link replaces what was stored for it
    // (undo brings that back, not unlink).
    const initial = { "drawn-1": ["rg-other"] };
    const linked = linkShapes([rect, line], pumpLink, blueprint(initial));
    expect(linked["drawn-1"]).not.toContain("rg-other");
    applyRuleOutputToShape(rect, rect.id(), firing, {});

    const unlinked = unlinkShapes([rect, line], blueprint(linked));

    expect([rect.attrs, line.attrs]).toEqual(before);
    expect(unlinked).toEqual({});
  });

  it("re-linking to another asset swaps the asset's groups", () => {
    const rect = drawnRect();
    const linked = linkShapes([rect], pumpLink, blueprint());
    const relinked = linkShapes(
      [rect],
      { kind: "asset", externalId: "pump-2", name: "Pump 2" },
      blueprint(linked)
    );
    expect(relinked).toEqual({ "drawn-1": ["rg-sheet", "rg-other"] });
    expect(rect.attrs.coreAssetExternalId).toBe("pump-2");
  });

  it("never links documents, chips or diagram boxes through the drawing path", () => {
    const box = diagramBox();
    const chip = new Rect({
      id: "chip-1",
      userGenerated: true,
      name: "drawing",
      coreTimeseriesExternalId: "ts-1",
    }).shape;
    const boxBefore = { ...box.attrs };
    const chipBefore = { ...chip.attrs };

    expect(linkShapes([box, chip], pumpLink, blueprint())).toEqual({});
    expect(box.attrs).toEqual(boxBefore);
    expect(chip.attrs).toEqual(chipBefore);
  });
});
