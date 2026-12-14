/**
 * REGRESSION: drawings linked to a time series use the time series rule pipeline without becoming
 * chips, and chips keep working exactly as before.
 *
 * LOCK: a time series link carries the `manualLink: "timeseries"` marker; chip-only lookups
 * (`isTimeSeriesChip`) skip marked shapes; the drawing gets a chip-navy 3 px outline, is tinted
 * by a firing rule like a chip (tint follows its outline) and never shows a value.
 */
import Konva from "konva";
import { describe, expect, it } from "vitest";

import {
  applyRuleOutputToShape,
  collectTimeseriesIdsFromOrnateExport,
  isTimeSeriesTagShape,
} from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import { TIME_SERIES_CHIP_COLOR } from "@/Blueprint/utils/annotation-targets";
import { syncTsRuleTintOverlay, tsRuleTintOverlayId } from "@/Blueprint/utils/canvas-rule-apply";
import { deriveShapeRuleGroups } from "@/Blueprint/utils/rule-targeting";
import { linkShapes, unlinkShapes } from "@/Blueprint/utils/shape-links";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";

const ruleGroups = [
  makeRuleGroup({ id: "rg-untagged", tags: [] }),
  makeRuleGroup({ id: "rg-ts", tags: ["ts-1"] }),
];
const tsLink = {
  kind: "timeseries" as const,
  externalId: "ts-1",
  space: "cdf_cdm",
  name: "Flow",
  unit: "m3/h",
};

function onLayer<T extends Konva.Shape>(node: T): T {
  const stage = new Konva.Stage({ container: document.createElement("div") });
  const layer = new Konva.Layer();
  stage.add(layer);
  layer.add(node);
  return node;
}

const drawn = {
  rect: () =>
    onLayer(
      new Konva.Rect({
        id: "drawn-rect",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        x: 10,
        y: 10,
        width: 40,
        height: 20,
        fill: "yellow",
        stroke: "black",
        strokeWidth: 8,
      })
    ),
  circle: () =>
    onLayer(
      new Konva.Circle({
        id: "drawn-circle",
        type: "CIRCLE",
        name: "drawing",
        userGenerated: true,
        x: 100,
        y: 100,
        radius: 20,
        fill: "yellow",
        stroke: "black",
        strokeWidth: 8,
      })
    ),
  line: () =>
    onLayer(
      new Konva.Line({
        id: "drawn-line",
        type: "LINE",
        name: "drawing",
        userGenerated: true,
        points: [0, 0, 40, 40],
        stroke: "black",
        strokeWidth: 8,
      })
    ),
};

const tintOf = (node: Konva.Node) =>
  node.getLayer()?.findOne(`#${tsRuleTintOverlayId(node.id())}`) as Konva.Shape | undefined;

describe("drawings linked to a time series", () => {
  it.each(Object.entries(drawn))("a %s gets the chip-navy 3 px outline", (_kind, make) => {
    const node = make();
    linkShapes([node], tsLink, { ruleGroups });
    expect(node.attrs).toMatchObject({
      stroke: TIME_SERIES_CHIP_COLOR,
      strokeWidth: 3,
      strokeScaleEnabled: false,
      manualLink: "timeseries",
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesUnit: "m3/h",
    });
    expect(node.attrs.fill).toBe(node.attrs.type === "LINE" ? undefined : "transparent");
    expect(isTimeSeriesTagShape(node)).toBe(true);
  });

  it("get the groups whose scope includes the series, like chips, and derive them the same way", () => {
    const binding = (view: string) => ({
      space: "cdf_cdm",
      view,
      version: "v1",
      property: "latest_value",
      extractor: "CURRENT_VALUE",
    });
    const tsRule = makeRule({ propertyBinding: [binding("CogniteTimeSeries")] });
    const assetRule = makeRule({ propertyBinding: [binding("CogniteAsset")] });
    const scoped = [
      makeRuleGroup({ id: "rg-all-ts", tags: [], rules: [tsRule] }),
      makeRuleGroup({ id: "rg-all-assets", tags: [], rules: [assetRule] }),
      makeRuleGroup({ id: "rg-ts", tags: ["ts-1"], rules: [tsRule] }),
      makeRuleGroup({ id: "rg-foreign", tags: ["ts-2"], rules: [tsRule] }),
    ];
    const node = drawn.rect();
    // Untagged time series groups apply to every series; a foreign tag never does; asset rules
    // never run on a time series.
    const next = linkShapes([node], tsLink, { ruleGroups: scoped, shapeRuleGroups: {} });
    expect(next).toEqual({ "drawn-rect": ["rg-all-ts", "rg-ts"] });

    const derived = deriveShapeRuleGroups(
      makeBlueprintDefinition({
        ornateShapes: [{ className: "Rect", attrs: { ...node.attrs }, children: [] }],
        ruleGroups: scoped,
        shapeRuleGroups: { "drawn-rect": ["rg-foreign", "rg-all-assets"] },
      }),
      undefined
    );
    expect(derived).toEqual({ "drawn-rect": ["rg-all-ts", "rg-ts"] });
  });

  it("are tinted by a firing rule along their own outline", () => {
    const rect = drawn.rect();
    const circle = drawn.circle();
    const line = drawn.line();
    linkShapes([rect, circle, line], tsLink, { ruleGroups });

    for (const node of [rect, circle, line]) syncTsRuleTintOverlay(node, node.id(), "#22c55e");

    expect(tintOf(rect)?.getClassName()).toBe("Rect");
    const ellipse = tintOf(circle) as Konva.Ellipse;
    expect(ellipse.getClassName()).toBe("Ellipse");
    expect(ellipse.radiusX()).toBeGreaterThanOrEqual(20);
    const lineTint = tintOf(line) as Konva.Line;
    expect(lineTint.getClassName()).toBe("Line");
    expect(lineTint.points()).toEqual([0, 0, 40, 40]);
    expect(lineTint.stroke()).toBe("rgb(34, 197, 94)");
    expect(lineTint.strokeWidth()).toBe(3);

    syncTsRuleTintOverlay(line, line.id(), undefined);
    expect(tintOf(line)).toBeUndefined();
  });

  it("are left to the overlay by async rule paint, like chips", () => {
    const node = drawn.circle();
    linkShapes([node], tsLink, { ruleGroups });
    applyRuleOutputToShape(node, node.id(), [{ id: "rg-ts", fill: "#ef4444" }], {});
    expect(node.stroke()).toBe(TIME_SERIES_CHIP_COLOR);
    expect(node.fill()).toBe("transparent");
  });

  it("unlinking returns the drawing to its saved style and drops the series' groups", () => {
    const node = drawn.line();
    const before = { ...node.attrs };
    const linked = linkShapes([node], tsLink, { ruleGroups, shapeRuleGroups: {} });
    expect(unlinkShapes([node], { ruleGroups, shapeRuleGroups: linked })).toEqual({});
    expect(node.attrs).toEqual(before);
  });
});

describe("time series chips", () => {
  const chip = () =>
    onLayer(
      new Konva.Rect({
        id: "chip-1",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        x: 10,
        y: 20,
        width: 200,
        height: 24,
        fill: "#1A1A2E",
        stroke: "#1A1A2E",
        strokeWidth: 0,
        coreTimeseriesExternalId: "ts-1",
      })
    );

  it("keep their rectangle tint", () => {
    const node = chip();
    syncTsRuleTintOverlay(node, "chip-1", "#22c55e");
    const tint = tintOf(node);
    expect(tint?.getClassName()).toBe("Rect");
    expect(tint?.attrs).toMatchObject({
      x: 10,
      y: 20,
      width: 200,
      height: 24,
      fill: "rgb(34, 197, 94)",
      strokeWidth: 0,
      decorationOf: "chip-1",
      preventSerialize: true,
    });
  });

  it("are the only shapes that count as 'on the canvas' for a series", () => {
    const ids = collectTimeseriesIdsFromOrnateExport([
      {
        className: "Rect",
        attrs: { id: "chip-1", coreTimeseriesExternalId: "ts-chip" },
        children: [],
      },
      {
        className: "Circle",
        attrs: { id: "drawn", coreTimeseriesExternalId: "ts-drawn", manualLink: "timeseries" },
        children: [],
      },
    ]);
    expect([...ids]).toEqual(["ts-chip"]);
  });

  it("are never linked or restyled by the drawing link path", () => {
    const node = chip();
    const before = { ...node.attrs };
    expect(linkShapes([node], tsLink, { ruleGroups })).toEqual({});
    expect(node.attrs).toEqual(before);
  });
});
