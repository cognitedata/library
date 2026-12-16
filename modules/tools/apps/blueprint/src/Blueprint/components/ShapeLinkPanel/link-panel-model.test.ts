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

describe("linkedResourceOf", () => {
  it("reads an asset link with its name and space", () => {
    expect(
      linkedResourceOf(
        rect({ coreAssetExternalId: "a-1", coreAssetName: "Pump", coreAssetSpace: "sp" })
      )
    ).toEqual({ kind: "asset", externalId: "a-1", name: "Pump", space: "sp" });
  });

  it("prefers the time series of a chip that also carries its asset", () => {
    expect(
      linkedResourceOf(rect({ coreAssetExternalId: "a-1", coreTimeseriesExternalId: "ts-1" }))
    ).toMatchObject({ kind: "timeseries", externalId: "ts-1", name: "ts-1" });
  });

  it("reads a sheet's own file, and nothing for an unlinked shape", () => {
    expect(
      linkedResourceOf(
        new Konva.Group({
          type: "FILE_URL",
          fileName: "Plan.pdf",
          fileReference: { externalId: "f-1", space: "files" },
        })
      )
    ).toEqual({ kind: "file", externalId: "f-1", name: "Plan.pdf", space: "files" });
    expect(linkedResourceOf(rect({}))).toBeUndefined();
    expect(linkedResourceOf(undefined)).toBeUndefined();
  });
});

describe("cdfResourceOf", () => {
  it("maps each kind to the Fusion resource type", () => {
    expect(cdfResourceOf({ kind: "timeseries", externalId: "t", name: "t" })).toEqual({
      type: "timeSeries",
      externalId: "t",
    });
    expect(cdfResourceOf({ kind: "asset", externalId: "a", name: "a", space: "s" })).toEqual({
      type: "asset",
      externalId: "a",
      space: "s",
    });
  });
});

describe("webLinksOf", () => {
  it("returns the node's links, or none", () => {
    const links = [{ name: "A", url: "https://a.example" }];
    expect(webLinksOf(rect({ links }))).toBe(links);
    expect(webLinksOf(rect({}))).toEqual([]);
  });
});

describe("summarizeLinkSelection", () => {
  it("counts linked items and offers both kinds for drawings", () => {
    const summary = summarizeLinkSelection([
      drawing({ coreAssetExternalId: "a-1", manualLink: "asset" }),
      drawing(),
    ]);
    expect(summary).toMatchObject({
      multiple: true,
      linkableCount: 2,
      linkedCount: 1,
      linked: undefined,
      kinds: ["asset", "timeseries"],
    });
  });

  it("offers no link kinds once a sheet is in the selection", () => {
    const summary = summarizeLinkSelection([drawing(), new Konva.Group({ type: "FILE_URL" })]);
    expect(summary).toMatchObject({ linkableCount: 1, kinds: [] });
  });
});
