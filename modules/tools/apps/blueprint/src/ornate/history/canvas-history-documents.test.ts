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

import { CogniteOrnate } from "../ornate";
import { FileURL, Rect } from "../shapes";
import { pdfToImage } from "../shapes/file-url/pdf-to-image";

function mockImage(width = 100, height = 100): HTMLImageElement {
  const image = new Image();
  Object.defineProperty(image, "naturalWidth", { value: width, configurable: true });
  Object.defineProperty(image, "naturalHeight", { value: height, configurable: true });
  Object.defineProperty(image, "width", { value: width, configurable: true });
  Object.defineProperty(image, "height", { value: height, configurable: true });
  return image;
}

describe("canvas history of documents", () => {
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
    mountOrnateContainer("history-docs-host");
    ornate = new CogniteOrnate({ container: "#history-docs-host" });
    ornate.registerFileUrlExplodeMerge({
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.clearAllMocks();
  });

  const addDocument = (id: string, x = 0) => {
    const doc = new FileURL({
      id,
      type: "FILE_URL",
      name: "FILE_URL",
      x,
      y: 0,
      width: 200,
      height: 150,
      mimeType: "pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    ornate.addShape([doc]);
    return doc;
  };

  it("assigns a drawing wrapper id of drawings-<fileId> that never equals the document id", () => {
    addDocument("doc-1");
    ornate.addShape([
      new Rect({
        id: "d-1",
        x: 5,
        y: 5,
        width: 20,
        height: 20,
        groupId: "doc-1",
        userGenerated: true,
      }),
    ]);

    const wrapper = ornate.groups["doc-1"];
    expect(wrapper).toBeTruthy();
    expect(wrapper.id()).toBe("drawings-doc-1");
    expect(wrapper.id()).not.toBe("doc-1");
    expect(wrapper.attrs.wrapsFileId).toBe("doc-1");
    expect(wrapper.findOne("#d-1")).toBeTruthy();
  });

  it("undoes and redoes deleting a document along with its drawing wrapper", () => {
    addDocument("doc-1");
    ornate.addShape([
      new Rect({
        id: "d-1",
        x: 5,
        y: 5,
        width: 20,
        height: 20,
        groupId: "doc-1",
        userGenerated: true,
      }),
    ]);
    ornate.history.rebase();

    (ornate.stage.findOne("#doc-1") as Konva.Node | undefined)?.destroy();
    ornate.groups["doc-1"]?.destroy();
    Reflect.deleteProperty(ornate.groups, "doc-1");
    ornate.emitSaveEvent({ history: "Delete" });

    expect(ornate.stage.findOne("#doc-1")).toBeFalsy();
    ornate.history.undo();
    expect(ornate.stage.findOne("#doc-1")).toBeTruthy();
    expect(ornate.groups["doc-1"]?.id()).toBe("drawings-doc-1");
    ornate.history.redo();
    expect(ornate.stage.findOne("#doc-1")).toBeFalsy();
  });
});
