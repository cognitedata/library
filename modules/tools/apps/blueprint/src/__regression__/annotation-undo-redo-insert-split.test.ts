import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/worker; stubbed to test undo/redo logic without PDF rendering.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import {
  addAnnotationShapesInChunks,
  diagramAnnotationPreviewBoundsOnMainLayer,
} from "@/Blueprint/utils/annotation-canvas";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import { CogniteOrnate } from "@/ornate";
import { applyFileCascade } from "@/ornate/actions/cascade";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { FileURL, Rect } from "@/ornate/shapes";
import { pdfToImage } from "@/ornate/shapes/file-url/pdf-to-image";

describe("annotation insert and split undo/redo regression", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: new Image(),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    mountOrnateContainer("undo-redo-split-host");
    ornate = new CogniteOrnate({ container: "#undo-redo-split-host" });
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => ({}),
        updateShapeRuleGroups: () => {},
      })
    );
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

  function createDocumentWithPreview(id: string, x = 100, y = 100) {
    const doc = new FileURL({
      id,
      type: "FILE_URL",
      name: "FILE_URL",
      x,
      y,
      width: 200,
      height: 150,
      mimeType: "pdf",
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    const preview = new Konva.Rect({
      id: `prev-${id}`,
      x: 10,
      y: 10,
      width: 20,
      height: 20,
      name: "annotation",
    });
    (doc.shape as Konva.Group).add(preview);
    return { doc, preview };
  }

  function hydrateAnnotation(docId: string, preview: Konva.Node, annPrefix = "ann-1") {
    const shapeId = `${annPrefix}-shape-${docId}`;
    const rect = new Rect({
      id: shapeId,
      x: 0,
      y: 0,
      width: 0,
      height: 0,
      name: "drawing",
      parentFileId: docId,
    });
    addAnnotationShapesInChunks(ornate, [rect], [preview], docId, undefined, 150);
    return rect;
  }

  it("insert document, hydrate, undo, then redo cleans up and restores properly", () => {
    const { doc, preview } = createDocumentWithPreview("doc-insert", 100, 100);
    ornate.addShape([doc]);
    ornate.emitSaveEvent({ history: HISTORY_LABELS.addDocument });

    const rect = hydrateAnnotation("doc-insert", preview);
    const rectShapeId = "ann-1-shape-doc-insert";
    expect(ornate.layers.main.find(`#${rectShapeId}`).length).toBe(1);

    // Initial position matches preview bounds
    const expected = diagramAnnotationPreviewBoundsOnMainLayer(preview, ornate.layers.main);
    expect(rect.shape.x()).toBe(expected.x);
    expect(rect.shape.y()).toBe(expected.y);

    // Undo insert: document and its hydrated rects are removed
    expect(ornate.history.canUndo).toBe(true);
    ornate.history.undo();
    expect(ornate.layers.main.find("#doc-insert").length).toBe(0);
    expect(ornate.layers.main.find(`#${rectShapeId}`).length).toBe(0);

    // Redo insert: document is restored
    expect(ornate.history.canRedo).toBe(true);
    ornate.history.redo();
    const restoredDoc = ornate.getNodeById("doc-insert");
    expect(restoredDoc).toBeDefined();

    // When hydrated again after redo, rect lines up with preview
    const restoredPreview = new Konva.Rect({
      id: "prev-doc-insert-restored",
      x: 10,
      y: 10,
      width: 20,
      height: 20,
      name: "annotation",
    });
    (restoredDoc as Konva.Group).add(restoredPreview);
    const rehydratedRect = hydrateAnnotation("doc-insert", restoredPreview);
    const expectedAfterRedo = diagramAnnotationPreviewBoundsOnMainLayer(
      restoredPreview,
      ornate.layers.main
    );
    expect(rehydratedRect.shape.x()).toBe(expectedAfterRedo.x);
    expect(rehydratedRect.shape.y()).toBe(expectedAfterRedo.y);
  });

  it("split document, hydrate pages, move a page, undo, and redo keeps rects aligned", () => {
    // 1. Initial 3-page document
    const { doc: origDoc, preview: origPreview } = createDocumentWithPreview(
      "doc-split-orig",
      100,
      100
    );
    origDoc.shape.setAttr("PDFMaxPages", 3);
    origDoc.shape.setAttr("PDFCurrentPage", 1);
    ornate.addShape([origDoc]);
    hydrateAnnotation("doc-split-orig", origPreview, "ann-orig");
    ornate.history.rebase();

    // 2. Perform split into 3 pages
    ornate.history.refreshMeta();
    // Destroy original document's annotations
    ornate.stage.find(".drawing").forEach((n) => {
      if (n.attrs.parentFileId === "doc-split-orig") n.destroy();
    });
    origDoc.shape.destroy();

    const pages: FileURL[] = [];
    const previews: Konva.Node[] = [];
    for (let p = 1; p <= 3; p++) {
      const { doc: pageDoc, preview: pagePreview } = createDocumentWithPreview(
        `page-${p}`,
        100 + (p - 1) * 250,
        100
      );
      pageDoc.shape.setAttr("pageNumber", p);
      pageDoc.shape.setAttr("splitPage", true);
      pageDoc.shape.setAttr("splitSourceId", "doc-split-orig");
      pages.push(pageDoc);
      previews.push(pagePreview);
    }
    ornate.addShape(pages);
    ornate.emitSaveEvent({ history: HISTORY_LABELS.splitDocument });

    // Hydrate each page's annotations
    const pageRects = pages.map((page, i) =>
      hydrateAnnotation(page.shape.id(), previews[i], `ann-page-${i + 1}`)
    );

    // Verify each page's rect matches its preview
    for (let i = 0; i < 3; i++) {
      const exp = diagramAnnotationPreviewBoundsOnMainLayer(previews[i], ornate.layers.main);
      expect(pageRects[i].shape.x()).toBe(exp.x);
      expect(pageRects[i].shape.y()).toBe(exp.y);
    }

    // 3. User moves page 1 by (+50, +60)
    const page1 = pages[0].shape;
    const page1Prev = {
      x: page1.x(),
      y: page1.y(),
      scaleX: page1.scaleX(),
      scaleY: page1.scaleY(),
    };
    page1.x(page1.x() + 50);
    page1.y(page1.y() + 60);
    applyFileCascade(ornate, page1, page1Prev, [page1]);
    ornate.emitSaveEvent({ history: "Move" });

    // Verify page 1 rect followed page 1
    const expMoved = diagramAnnotationPreviewBoundsOnMainLayer(previews[0], ornate.layers.main);
    expect(pageRects[0].shape.x()).toBe(expMoved.x);
    expect(pageRects[0].shape.y()).toBe(expMoved.y);

    // 4. Undo Move: page 1 moves back, and its rect cascades back to original position
    ornate.history.undo();
    expect(page1.x()).toBe(100);
    expect(page1.y()).toBe(100);
    const expUnmoved = diagramAnnotationPreviewBoundsOnMainLayer(previews[0], ornate.layers.main);
    expect(pageRects[0].shape.x()).toBe(expUnmoved.x);
    expect(pageRects[0].shape.y()).toBe(expUnmoved.y);

    // 5. Undo Split: pages are removed (and their rects are cleaned up via isHydratedChild); origDoc restored
    ornate.history.undo();
    expect(ornate.layers.main.find("#page-1").length).toBe(0);
    expect(ornate.layers.main.find("#ann-page-1-shape-page-1").length).toBe(0);
    expect(ornate.layers.main.find("#doc-split-orig").length).toBe(1);

    // 6. Redo Split: pages restored
    ornate.history.redo();
    expect(ornate.layers.main.find("#page-1").length).toBe(1);
    expect(ornate.layers.main.find("#page-2").length).toBe(1);
    const restoredPage1 = ornate.getNodeById("page-1") as Konva.Group;
    expect(restoredPage1).toBeDefined();
    expect(restoredPage1.x()).toBe(100);
    expect(restoredPage1.y()).toBe(100);

    // 7. Redo Move: page 1 moves forward again to (+50, +60)
    ornate.history.redo();
    const page1AfterRedo = ornate.getNodeById("page-1");
    expect(page1AfterRedo?.x()).toBe(150);
    expect(page1AfterRedo?.y()).toBe(160);
  });
});
