import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/PDF.js; stubbed to keep clipboard tests fast and headless.
vi.mock("../shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { drawingWrapperId } from "../drawing-wrapper";
import { CogniteOrnate } from "../ornate";
import { FileURL, Rect } from "../shapes";
import { pdfToImage } from "../shapes/file-url/pdf-to-image";

import { clearClipboard } from "./clipboard";
import { executeCopy, executePaste } from "./execute";

function mockImage(width = 100, height = 100): HTMLImageElement {
  const image = new Image();
  for (const key of ["naturalWidth", "width"]) {
    Object.defineProperty(image, key, { value: width, configurable: true });
  }
  for (const key of ["naturalHeight", "height"]) {
    Object.defineProperty(image, key, { value: height, configurable: true });
  }
  return image;
}

describe("copy / paste of a document with its drawings", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: mockImage(),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    mountOrnateContainer("clipboard-docs-host");
    ornate = new CogniteOrnate({ container: "#clipboard-docs-host" });
    ornate.registerFileUrlExplodeMerge({
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    ornate.history.rebase();
    clearClipboard();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    clearClipboard();
    vi.clearAllMocks();
  });

  const setup = () => {
    ornate.addShape([
      new FileURL({
        id: "doc-1",
        type: "FILE_URL",
        name: "FILE_URL",
        x: 0,
        y: 0,
        width: 200,
        height: 150,
        mimeType: "pdf",
        getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      }),
    ]);
    ornate.addShape([
      new Rect({
        id: "rect-1",
        x: 5,
        y: 5,
        width: 20,
        height: 20,
        groupId: "doc-1",
        userGenerated: true,
      }),
    ]);
  };

  const wrappers = () =>
    ornate.layers.main.getChildren().filter((n) => n.attrs.type === "GROUP") as Konva.Group[];

  it("gives the copy its own wrapper keyed to the new document id", () => {
    setup();
    ornate.getNodeById("rect-1")!.setAttr("locked", true);
    const doc = ornate.getNodeById("doc-1", { silent: true }) as Konva.Node;
    expect(executeCopy(ornate, [doc, ornate.getNodeById("rect-1")!])).toBe(2);
    const pasted = executePaste(ornate);
    const copy = pasted.find((n) => n.attrs.type === "FILE_URL");
    expect(copy).toBeDefined();
    const newId = copy?.id() as string;
    expect(newId).not.toBe("doc-1");

    const byWrapsId = new Map(wrappers().map((w) => [String(w.attrs.wrapsFileId), w]));
    // Original wrapper is untouched; the copy has a wrapper of its own.
    expect(byWrapsId.get("doc-1")?.id()).toBe(drawingWrapperId("doc-1"));
    expect(byWrapsId.get(newId)?.id()).toBe(drawingWrapperId(newId));
    expect(wrappers()).toHaveLength(2);
    // Wrapper ids are unique and never equal to a document id.
    const ids = ornate.layers.main.getChildren().map((n) => n.id());
    expect(new Set(ids).size).toBe(ids.length);
    expect(byWrapsId.get(newId)?.getChildren()).toHaveLength(1);
    expect(byWrapsId.get(newId)?.getChildren()[0].attrs.locked).toBe(true);
    expect(byWrapsId.get("doc-1")?.getChildren()).toHaveLength(1);
  });
});
