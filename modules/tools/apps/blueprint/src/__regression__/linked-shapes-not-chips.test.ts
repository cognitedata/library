/**
 * REGRESSION: a drawing or text the user linked to a time series is not a time series chip.
 *
 * History: Populate time series said "Already on blueprint" for a series that only had a linked
 * shape, and the Data navigator and value overlay counted linked shapes as chips.
 *
 * LOCK: chip finders use `isTimeSeriesChip`. Save/load guards and rule evaluation stay inclusive
 * (a linked shape still gets rule colors), so `collectCanvasTsExternalIds` keeps counting them.
 */
import {
  collectCanvasTsChipExternalIds,
  collectCanvasTsExternalIds,
  collectCanvasTsTags,
} from "@/Blueprint/utils/canvas-timeseries-ids";
import { linkShapes } from "@/Blueprint/utils/shape-links";
import type { OrnateShapeObject } from "@/ornate";
import Konva from "konva";
import { describe, expect, it } from "vitest";

describe("shapes linked to a time series", () => {
  const exported = (node: Konva.Node): OrnateShapeObject =>
    ({
      className: node.getClassName(),
      attrs: { ...node.attrs },
      children: [],
    }) as OrnateShapeObject;

  it("do not make Populate time series say the series is already on the blueprint", () => {
    const drawn = new Konva.Rect({
      id: "drawn",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
    });
    const text = new Konva.Text({ id: "label", type: "TEXT", name: "drawing", text: "Level" });
    const target = { kind: "timeseries", externalId: "LI-100", name: "Level LI-100" } as const;
    linkShapes([drawn, text], target, { ruleGroups: [] });
    const chip = {
      className: "Rect",
      attrs: { id: "chip", coreTimeseriesExternalId: "TI-200", coreTimeseriesName: "TI-200" },
      children: [],
    } as unknown as OrnateShapeObject;
    const source = [exported(drawn), exported(text), chip];

    expect(collectCanvasTsChipExternalIds(source)).toEqual(new Set(["TI-200"]));
    expect(collectCanvasTsTags(source)).toEqual(new Set(["TI-200"]));
    expect(collectCanvasTsExternalIds(source)).toEqual(new Set(["LI-100", "TI-200"]));
  });
});
