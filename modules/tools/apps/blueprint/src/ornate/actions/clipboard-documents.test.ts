import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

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

describe("copy / paste of a document with its drawings", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    const image = new Image();
    Object.defineProperty(image, "naturalWidth", { value: 100, configurable: true });
    Object.defineProperty(image, "naturalHeight", { value: 100, configurable: true });
    vi.mocked(pdfToImage).mockResolvedValue({
      image,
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

  it("pastes a document copy with a fresh drawing wrapper id", () => {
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
        x: 10,
        y: 10,
        width: 20,
        height: 20,
        groupId: "doc-1",
        userGenerated: true,
      }),
    ]);

    const doc = ornate.stage.findOne("#doc-1") as Konva.Node;
    executeCopy(ornate, [doc]);
    executePaste(ornate);

    const docs = ornate.layers.main.getChildren().filter((n) => n.attrs.type === "FILE_URL");
    expect(docs).toHaveLength(2);
    const pastedDoc = docs.find((n) => n.id() !== "doc-1")!;
    expect(ornate.groups[pastedDoc.id()]?.id()).toBe(drawingWrapperId(pastedDoc.id()));
  });
});
