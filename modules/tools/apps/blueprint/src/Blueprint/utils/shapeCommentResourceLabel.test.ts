import Konva from "konva";
import { describe, expect, it } from "vitest";

import type { CogniteOrnate } from "@/ornate";

import {
  getRuleAlertShapeLabel,
  getShapeCommentAttrs,
  getShapeCommentResourceContext,
  getShapeCommentResourceLabel,
} from "./shapeCommentResourceLabel";

const ornateShapes = [
  {
    attrs: {
      id: "file-shape",
      type: "FILE_URL",
      fileName: "P&ID.pdf",
      mimeType: "application/pdf",
    },
  },
  {
    attrs: {
      id: "ts-shape",
      type: "RECT",
      name: "drawing",
      coreTimeseriesExternalId: "ts-001",
      coreTimeseriesName: "Pressure",
      coreTimeseriesSpace: "sp_ts",
    },
  },
  {
    attrs: {
      id: "asset-shape",
      coreAssetExternalId: "asset-001",
      coreAssetName: "Pump A",
      coreAssetSpace: "sp_asset",
    },
  },
  {
    attrs: {
      id: "markup-shape",
      type: "RECT",
      name: "drawing",
      parentFileId: "file-shape",
    },
  },
  {
    attrs: { id: "text-shape", type: "TEXT", text: "  hello   world  " },
  },
];

describe("getShapeCommentResourceContext", () => {
  it("returns empty context when shape id is missing", () => {
    expect(getShapeCommentResourceContext(null, ornateShapes)).toEqual({
      name: "",
      resourceType: "unknown",
    });
  });

  it("resolves FILE_URL shapes", () => {
    expect(getShapeCommentResourceContext("file-shape", ornateShapes)).toEqual({
      name: "P&ID.pdf",
      resourceType: "file",
      fileHint: "application/pdf",
    });
  });

  it("resolves time series shapes", () => {
    expect(getShapeCommentResourceContext("ts-shape", ornateShapes)).toEqual({
      name: "Pressure",
      externalId: "ts-001",
      instanceSpace: "sp_ts",
      resourceType: "timeseries",
    });
  });

  it("resolves asset shapes", () => {
    expect(getShapeCommentResourceContext("asset-shape", ornateShapes)).toEqual({
      name: "Pump A",
      externalId: "asset-001",
      instanceSpace: "sp_asset",
      resourceType: "asset",
    });
  });

  it("resolves markup anchored to a parent file", () => {
    expect(getShapeCommentResourceContext("markup-shape", ornateShapes)).toEqual({
      name: "P&ID.pdf · markup",
      resourceType: "markup",
    });
  });

  it("truncates text shapes", () => {
    expect(getShapeCommentResourceContext("text-shape", ornateShapes)).toEqual({
      name: "hello world",
      resourceType: "text",
    });
  });
});

describe("getShapeCommentResourceLabel", () => {
  it("returns the display name from context", () => {
    expect(getShapeCommentResourceLabel("asset-shape", ornateShapes)).toBe("Pump A");
  });
});

describe("getRuleAlertShapeLabel", () => {
  it("labels diagram markup with parent file name", () => {
    expect(getRuleAlertShapeLabel("markup-shape", ornateShapes)).toBe("P&ID.pdf · markup");
  });

  it("falls back to diagram markup without parent file", () => {
    const shapes = [{ attrs: { id: "solo", type: "CIRCLE", name: "drawing" } }];
    expect(getRuleAlertShapeLabel("solo", shapes)).toBe("Diagram markup");
  });

  it("uses resource label for non-diagram anchors", () => {
    expect(getRuleAlertShapeLabel("asset-shape", ornateShapes)).toBe("Pump A");
  });

  it("labels TS drawing rects as diagram markup", () => {
    expect(getRuleAlertShapeLabel("ts-shape", ornateShapes)).toBe("Diagram markup");
  });
});

describe("getShapeCommentAttrs with ornate stage", () => {
  it("finds node by id in live Konva layer", () => {
    const layer = new Konva.Layer();
    const rect = new Konva.Rect({ id: "stage-shape", type: "RECT", width: 10, height: 10 });
    layer.add(rect);
    const nestedGroup = new Konva.Group({ id: "grp-1" });
    const nestedRect = new Konva.Rect({ id: "nested-shape", type: "CIRCLE", width: 5, height: 5 });
    nestedGroup.add(nestedRect);
    layer.add(nestedGroup);

    const mockOrnate = { layers: { main: layer } } as unknown as CogniteOrnate;
    const attrs = getShapeCommentAttrs("stage-shape", undefined, mockOrnate);
    expect(attrs).toBeDefined();
    expect(attrs?.type).toBe("RECT");
  });

  it("finds nested node in Konva container via walk", () => {
    const layer = new Konva.Layer();
    const group = new Konva.Group({ id: "g1" });
    const child = new Konva.Rect({ id: "child-id", type: "ELLIPSE", width: 5, height: 5 });
    group.add(child);
    layer.add(group);

    const mockOrnate = { layers: { main: layer } } as unknown as CogniteOrnate;
    const attrs = getShapeCommentAttrs("child-id", undefined, mockOrnate);
    expect(attrs?.type).toBe("ELLIPSE");
  });

  it("returns undefined when ornate has no layers", () => {
    const mockOrnate = {} as unknown as CogniteOrnate;
    expect(getShapeCommentAttrs("any", undefined, mockOrnate)).toBeUndefined();
  });
});

describe("additional resource contexts", () => {
  it("resolves coreFileExternalId shapes", () => {
    const shapes = [{ attrs: { id: "file-linked", coreFileExternalId: "file-abc-1234567890" } }];
    expect(getShapeCommentResourceContext("file-linked", shapes)).toMatchObject({
      resourceType: "file",
      externalId: "file-abc-1234567890",
    });
  });

  it("returns unknown for missing shape attrs", () => {
    expect(getShapeCommentResourceContext("missing", ornateShapes)).toEqual({
      name: "",
      resourceType: "unknown",
    });
  });

  it("labels geometric markup shapes without parent file", () => {
    const shapes = [{ attrs: { id: "line-1", type: "LINE", name: "drawing" } }];
    expect(getShapeCommentResourceContext("line-1", shapes)).toEqual({
      name: "Diagram markup",
      resourceType: "markup",
    });
  });

  it("truncates long external ids when display name is missing", () => {
    const longId = "a".repeat(80);
    const shapes = [{ attrs: { id: "asset-long", coreAssetExternalId: longId } }];
    const ctx = getShapeCommentResourceContext("asset-long", shapes);
    expect(ctx.name.length).toBeLessThanOrEqual(56);
    expect(ctx.resourceType).toBe("asset");
  });

  it("labels parentAssetShapeId shapes as timeseries resources", () => {
    const shapes = [
      {
        attrs: {
          id: "nested-ts",
          parentFileId: "file-1",
          parentAssetShapeId: "asset-parent",
          coreTimeseriesExternalId: "ts-1",
        },
      },
    ];
    expect(getShapeCommentResourceContext("nested-ts", shapes)).toMatchObject({
      resourceType: "timeseries",
      externalId: "ts-1",
    });
  });

  it("getRuleAlertShapeLabel uses file name for FILE_URL containers", () => {
    const shapes = [{ attrs: { id: "file-1", type: "FILE_URL", fileName: "P&ID.pdf" } }];
    expect(getRuleAlertShapeLabel("file-1", shapes)).toBe("P&ID.pdf");
  });
});
