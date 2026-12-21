import Konva from "konva";
import { describe, expect, it } from "vitest";
import {
  cdfResourceOf,
  linkedResourceOf,
  summarizeLinkSelection,
  webLinksOf,
} from "./link-panel-model";

const rect = (attrs: Record<string, unknown>) => new Konva.Rect({ type: "RECT", ...attrs });
const drawing = (attrs: Record<string, unknown> = {}) =>
  rect({ name: "drawing", userGenerated: true, ...attrs });

describe("link-panel-model", () => {
  it("linkedResourceOf reads asset, timeseries (preferred over asset), file, or undefined", () => {
    expect(
      linkedResourceOf(
        rect({ coreAssetExternalId: "a-1", coreAssetName: "Pump", coreAssetSpace: "sp" })
      )
    ).toEqual({
      kind: "asset",
      externalId: "a-1",
      name: "Pump",
      space: "sp",
    });
    expect(
      linkedResourceOf(rect({ coreAssetExternalId: "a-1", coreTimeseriesExternalId: "ts-1" }))
    ).toMatchObject({
      kind: "timeseries",
      externalId: "ts-1",
    });
    expect(linkedResourceOf(rect({}))).toBeUndefined();
  });

  it("cdfResourceOf and webLinksOf map resources and links", () => {
    expect(cdfResourceOf({ kind: "timeseries", externalId: "t", name: "t" })).toEqual({
      type: "timeSeries",
      externalId: "t",
    });
    const links = [{ name: "A", url: "https://a.example" }];
    expect(webLinksOf(rect({ links }))).toBe(links);
    expect(webLinksOf(rect({}))).toEqual([]);
  });

  it("summarizeLinkSelection counts linked items and blocks kinds when a sheet is selected", () => {
    expect(
      summarizeLinkSelection([
        drawing({ coreAssetExternalId: "a-1", manualLink: "asset" }),
        drawing(),
      ])
    ).toMatchObject({
      multiple: true,
      linkableCount: 2,
      linkedCount: 1,
      kinds: ["asset", "timeseries"],
    });
    expect(
      summarizeLinkSelection([drawing(), new Konva.Group({ type: "FILE_URL" })])
    ).toMatchObject({
      linkableCount: 1,
      kinds: [],
    });
  });
});
