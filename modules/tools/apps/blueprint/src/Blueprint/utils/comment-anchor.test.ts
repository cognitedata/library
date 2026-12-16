import { createKonvaStage } from "@/test-utils/konva-mock";
import Konva from "konva";
import { describe, expect, it } from "vitest";
import {
  type CommentAnchorShape,
  hasCommentAnchor,
  resolveCommentAnchorOnCanvas,
  resolveCommentAnchors,
} from "./comment-anchor";

const sheetRef = { space: "sp_files", externalId: "pid-001.pdf" };

function shape(attrs: Record<string, unknown>, children: CommentAnchorShape[] = []) {
  return { attrs, children };
}

const sheet = shape({
  id: "sheet-1",
  type: "FILE_URL",
  fileReference: { ...sheetRef, view: { externalId: "CogniteFile" } },
});

describe("resolveCommentAnchors", () => {
  it("reads a time series link, preferring it over an asset link", () => {
    const anchors = resolveCommentAnchors(
      [
        shape({
          id: "ts",
          coreTimeseriesExternalId: " ts-1 ",
          coreTimeseriesSpace: "sp_ts",
          coreAssetExternalId: "asset-1",
        }),
      ],
      ["ts"]
    );
    expect(anchors.get("ts")).toEqual({
      linkedResource: { externalId: "ts-1", space: "sp_ts", type: "timeseries" },
    });
  });

  it("reads an asset link without a space", () => {
    const anchors = resolveCommentAnchors(
      [shape({ id: "a", coreAssetExternalId: "asset-1" })],
      ["a"]
    );
    expect(anchors.get("a")?.linkedResource).toEqual({
      externalId: "asset-1",
      space: undefined,
      type: "asset",
    });
  });

  it("finds the sheet through parentFileId, a drawing wrapper, nesting and an asset host", () => {
    const tree = [
      sheet,
      shape({ id: "rect", parentFileId: "sheet-1", coreAssetExternalId: "asset-1" }),
      shape({ id: "drawings-sheet-1", type: "GROUP", wrapsFileId: "sheet-1" }, [
        shape({ id: "drawn" }),
      ]),
      shape({ id: "pill", parentAssetShapeId: "rect" }),
      shape({ id: "free" }),
    ];
    const anchors = resolveCommentAnchors(tree, ["rect", "drawn", "pill", "sheet-1", "free"]);

    expect(anchors.get("rect")).toEqual({
      linkedResource: { externalId: "asset-1", space: undefined, type: "asset" },
      sheetFile: sheetRef,
    });
    expect(anchors.get("drawn")).toEqual({ sheetFile: sheetRef });
    expect(anchors.get("pill")).toEqual({ sheetFile: sheetRef });
    expect(anchors.get("sheet-1")).toEqual({ sheetFile: sheetRef });
    expect(anchors.get("free")).toEqual({});
    expect(hasCommentAnchor(anchors.get("free"))).toBe(false);
  });

  it("finds the sheet of a shape inside the FILE_URL group", () => {
    const anchors = resolveCommentAnchors(
      [{ ...sheet, children: [shape({ id: "inner" })] }],
      ["inner"]
    );
    expect(anchors.get("inner")).toEqual({ sheetFile: sheetRef });
  });

  it("leaves out shapes that are not in the tree, and survives attachment cycles", () => {
    const anchors = resolveCommentAnchors(
      [shape({ id: "a", parentFileId: "b" }), shape({ id: "b", parentFileId: "a" })],
      ["a", "missing"]
    );
    expect(anchors.get("a")).toEqual({});
    expect(anchors.has("missing")).toBe(false);
  });

  it("ignores a sheet without a usable file reference", () => {
    const anchors = resolveCommentAnchors(
      [shape({ id: "s", type: "FILE_URL", fileReference: { externalId: "x" } })],
      ["s"]
    );
    expect(anchors.get("s")).toEqual({});
    expect(resolveCommentAnchors(undefined, ["s"]).size).toBe(0);
  });
});

describe("resolveCommentAnchorOnCanvas", () => {
  it("reads the live link and the sheet through Konva parents and attachments", () => {
    const { stage } = createKonvaStage();
    const layer = new Konva.Layer();
    stage.add(layer);
    const sheetGroup = new Konva.Group({
      id: "sheet-1",
      type: "FILE_URL",
      fileReference: sheetRef,
    });
    const wrapper = new Konva.Group({
      id: "drawings-sheet-1",
      type: "GROUP",
      wrapsFileId: "sheet-1",
    });
    const drawn = new Konva.Rect({ id: "drawn" });
    const linked = new Konva.Rect({
      id: "rect",
      parentFileId: "sheet-1",
      coreTimeseriesExternalId: "ts-9",
    });
    wrapper.add(drawn);
    layer.add(sheetGroup, wrapper, linked);

    expect(resolveCommentAnchorOnCanvas(stage, "drawn")).toEqual({ sheetFile: sheetRef });
    expect(resolveCommentAnchorOnCanvas(stage, "rect")).toEqual({
      linkedResource: { externalId: "ts-9", space: undefined, type: "timeseries" },
      sheetFile: sheetRef,
    });
    expect(resolveCommentAnchorOnCanvas(stage, "nowhere")).toBeUndefined();
  });
});
