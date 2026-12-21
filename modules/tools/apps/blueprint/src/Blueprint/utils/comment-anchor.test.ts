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
const shape = (attrs: Record<string, unknown>, children: CommentAnchorShape[] = []) => ({
  attrs,
  children,
});
const sheet = shape({
  id: "sheet-1",
  type: "FILE_URL",
  fileReference: { ...sheetRef, view: { externalId: "CogniteFile" } },
});

describe("comment-anchor", () => {
  it("resolves linked resources and sheet refs across wrappers, hosts, and cycles", () => {
    const tree = [
      sheet,
      shape({ id: "rect", parentFileId: "sheet-1", coreAssetExternalId: "asset-1" }),
      shape({ id: "drawings-sheet-1", type: "GROUP", wrapsFileId: "sheet-1" }, [
        shape({ id: "drawn" }),
      ]),
      shape({
        id: "ts",
        coreTimeseriesExternalId: " ts-1 ",
        coreTimeseriesSpace: "sp_ts",
        coreAssetExternalId: "a",
      }),
      shape({ id: "free" }),
    ];
    const anchors = resolveCommentAnchors(tree, ["rect", "drawn", "ts", "free"]);
    expect(anchors.get("rect")).toEqual({
      linkedResource: { externalId: "asset-1", space: undefined, type: "asset" },
      sheetFile: sheetRef,
    });
    expect(anchors.get("drawn")).toEqual({ sheetFile: sheetRef });
    expect(anchors.get("ts")?.linkedResource).toEqual({
      externalId: "ts-1",
      space: "sp_ts",
      type: "timeseries",
    });
    expect(hasCommentAnchor(anchors.get("free"))).toBe(false);
  });

  it("resolves live canvas anchors through Konva parents and attachments", () => {
    const { stage } = createKonvaStage();
    const layer = new Konva.Layer();
    stage.add(layer);
    layer.add(
      new Konva.Group({ id: "sheet-1", type: "FILE_URL", fileReference: sheetRef }),
      new Konva.Rect({ id: "rect", parentFileId: "sheet-1", coreTimeseriesExternalId: "ts-9" })
    );
    expect(resolveCommentAnchorOnCanvas(stage, "rect")).toEqual({
      linkedResource: { externalId: "ts-9", space: undefined, type: "timeseries" },
      sheetFile: sheetRef,
    });
    expect(resolveCommentAnchorOnCanvas(stage, "missing")).toBeUndefined();
  });
});
