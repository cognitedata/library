import Konva from "konva";
import { describe, expect, it } from "vitest";
import { fileUrlNodeHasPdfContent, fileUrlShapesFullyHydratedOnCanvas } from "./file-url-hydration";
import type { OrnateExport } from "./ornate";

describe("file-url-hydration", () => {
  it("detects whether a FILE_URL node has a hydrated pdf-content Image", () => {
    expect(fileUrlNodeHasPdfContent(new Konva.Rect({ x: 0, y: 0, width: 10, height: 10 }))).toBe(
      false
    );

    const group = new Konva.Group({ id: "file-1", type: "FILE_URL", name: "FILE_URL" });
    expect(fileUrlNodeHasPdfContent(group)).toBe(false);

    const pdfContent = new Konva.Group({ name: "pdf-content" });
    group.add(pdfContent);
    expect(fileUrlNodeHasPdfContent(group)).toBe(false);

    pdfContent.add(new Konva.Image({ image: new Image(), width: 100, height: 100 }));
    expect(fileUrlNodeHasPdfContent(group)).toBe(true);
  });

  it("requires hydrated FILE_URL nodes for fileUrlShapesFullyHydratedOnCanvas", () => {
    const shell = new Konva.Group({ id: "pdf-a", type: "FILE_URL", name: "FILE_URL" });
    const layer = {
      findOne: (sel: string) => (sel === "#pdf-a" ? shell : undefined),
    } as unknown as Konva.Layer;
    const shapes: OrnateExport = [
      { attrs: { id: "pdf-a", type: "FILE_URL" }, className: "Group", children: [] },
    ];

    expect(fileUrlShapesFullyHydratedOnCanvas(layer, [])).toBe(true);
    expect(fileUrlShapesFullyHydratedOnCanvas(layer, shapes)).toBe(false);

    const pdfContent = new Konva.Group({ name: "pdf-content" });
    pdfContent.add(new Konva.Image({ image: new Image(), width: 10, height: 10 }));
    shell.add(pdfContent);
    expect(fileUrlShapesFullyHydratedOnCanvas(layer, shapes)).toBe(true);
  });
});
