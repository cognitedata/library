import Konva from "konva";
import { describe, expect, it, vi } from "vitest";

import {
  fileUrlNodeHasPdfContent,
  fileUrlShapesFullyHydratedOnCanvas,
  fileUrlShapesLoadingOnCanvas,
} from "./file-url-hydration";
import type { OrnateExport } from "./ornate";
import { FileURL } from "./shapes/file-url/file-url";

describe("fileUrlNodeHasPdfContent", () => {
  it("returns false when node is not a Konva.Group", () => {
    const rect = new Konva.Rect({ x: 0, y: 0, width: 10, height: 10 });
    expect(fileUrlNodeHasPdfContent(rect)).toBe(false);
  });

  it("returns false for an empty FILE_URL shell (id present, children cleared on export)", () => {
    const group = new Konva.Group({
      id: "file-1",
      type: "FILE_URL",
      name: "FILE_URL",
    });
    expect(fileUrlNodeHasPdfContent(group)).toBe(false);
  });

  it("returns true when pdf-content contains an Image", () => {
    const group = new Konva.Group({ id: "file-1", type: "FILE_URL", name: "FILE_URL" });
    const pdfContent = new Konva.Group({ name: "pdf-content" });
    pdfContent.add(
      new Konva.Image({
        image: new Image(),
        width: 100,
        height: 100,
      })
    );
    group.add(pdfContent);
    expect(fileUrlNodeHasPdfContent(group)).toBe(true);
  });
});

describe("fileUrlShapesFullyHydratedOnCanvas", () => {
  it("returns true immediately when fileUrlShapes is empty", () => {
    const layer = {} as unknown as Konva.Layer;
    expect(fileUrlShapesFullyHydratedOnCanvas(layer, [])).toBe(true);
  });

  it("returns false when shape has no string id", () => {
    const layer = { findOne: () => undefined } as unknown as Konva.Layer;
    const shapes = [{ attrs: { type: "FILE_URL" }, className: "Group", children: [] }] as never;
    expect(fileUrlShapesFullyHydratedOnCanvas(layer, shapes)).toBe(false);
  });

  it("requires hydrated FILE_URL nodes, not only matching ids", () => {
    const shell = new Konva.Group({ id: "pdf-a", type: "FILE_URL", name: "FILE_URL" });
    const layer = {
      findOne: (selector: string) => (selector === "#pdf-a" ? shell : undefined),
    } as unknown as Konva.Layer;

    const fileUrlShapes: OrnateExport = [
      {
        attrs: { id: "pdf-a", type: "FILE_URL" },
        className: "Group",
        children: [],
      },
    ];

    expect(fileUrlShapesFullyHydratedOnCanvas(layer, fileUrlShapes)).toBe(false);

    const pdfContent = new Konva.Group({ name: "pdf-content" });
    pdfContent.add(new Konva.Image({ image: new Image(), width: 10, height: 10 }));
    shell.add(pdfContent);

    expect(fileUrlShapesFullyHydratedOnCanvas(layer, fileUrlShapes)).toBe(true);
  });

  it("returns false when pdf-content exists but has no Image child", () => {
    const group = new Konva.Group({ id: "file-2", type: "FILE_URL", name: "FILE_URL" });
    group.add(new Konva.Group({ name: "pdf-content" }));
    expect(fileUrlNodeHasPdfContent(group)).toBe(false);
  });

  it("returns false when findOne matches non-Group pdf-content name", () => {
    const group = new Konva.Group({ id: "file-3", type: "FILE_URL", name: "FILE_URL" });
    group.add(new Konva.Rect({ name: "pdf-content", width: 10, height: 10 }));
    expect(fileUrlNodeHasPdfContent(group)).toBe(false);
  });

  it("returns false when any FILE_URL in export list is missing on canvas", () => {
    const layer = { findOne: () => undefined } as unknown as Konva.Layer;
    const shapes: OrnateExport = [
      { attrs: { id: "a", type: "FILE_URL" }, className: "Group", children: [] },
      { attrs: { id: "b", type: "FILE_URL" }, className: "Group", children: [] },
    ];
    expect(fileUrlShapesFullyHydratedOnCanvas(layer, shapes)).toBe(false);
  });
});

describe("fileUrlShapesLoadingOnCanvas", () => {
  it("is true only while a sheet on the canvas is still loading", async () => {
    let resolveUrl!: (url: string) => void;
    const fileUrl = new FileURL({
      id: "loading-sheet",
      type: "FILE_URL",
      name: "FILE_URL",
      mimeType: "pdf",
      getURLFunc: () =>
        new Promise<string>((resolve) => {
          resolveUrl = resolve;
        }),
    });
    const node = fileUrl.shape;
    const layer = {
      findOne: (selector: string) => (selector === "#loading-sheet" ? node : undefined),
    } as unknown as Konva.Layer;
    const shapes: OrnateExport = [
      { attrs: { id: "loading-sheet", type: "FILE_URL" }, className: "Group", children: [] },
      { attrs: { id: "not-on-canvas", type: "FILE_URL" }, className: "Group", children: [] },
    ];

    expect(fileUrlShapesLoadingOnCanvas(layer, shapes)).toBe(true);
    expect(fileUrlShapesLoadingOnCanvas(layer, shapes.slice(1))).toBe(false);

    resolveUrl("about:blank");
    await vi.waitFor(() => expect(fileUrlShapesLoadingOnCanvas(layer, shapes)).toBe(false));
  });
});
