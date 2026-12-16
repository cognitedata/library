import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/worker; stubbed to test history operations without PDF rendering.
vi.mock("../shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";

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

const mainNodes = (ornate: CogniteOrnate) =>
  ornate.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize);

const byType = (ornate: CogniteOrnate, type: string) =>
  mainNodes(ornate).filter((n) => n.attrs.type === type);

const findAny = (ornate: CogniteOrnate, id: string) =>
  ornate.stage.findOne(`#${id}`) as Konva.Node | undefined;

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

  const addDrawing = (id: string, fileId: string) =>
    ornate.addShape([
      new Rect({ id, x: 5, y: 5, width: 20, height: 20, groupId: fileId, userGenerated: true }),
    ]);

  const addAnnotation = (id: string, fileId: string) =>
    ornate.addShape([
      new Rect({
        id,
        x: 10,
        y: 10,
        width: 8,
        height: 8,
        name: "drawing",
        parentFileId: fileId,
      }),
    ]);

  const deleteDocument = (fileId: string) => {
    for (const node of ornate.stage.find(".drawing")) {
      if (node.attrs.parentFileId === fileId) node.destroy();
    }
    // Like the Delete action: the drawing wrapper stays behind with the user's drawings.
    findAny(ornate, fileId)?.destroy();
  };

  it("gives the drawing wrapper its own id, so it never shares one with the document", () => {
    addDocument("doc-1");
    addDrawing("rect-1", "doc-1");
    const wrapper = ornate.groups["doc-1"];
    expect(wrapper.id()).not.toBe("doc-1");
    expect(wrapper.attrs.wrapsFileId).toBe("doc-1");
    expect(ornate.layers.main.find("#doc-1")).toHaveLength(1);
  });

  it("brings the PDF back when a document with a drawing and an annotation is deleted and undone", async () => {
    addDocument("doc-1");
    addDrawing("rect-1", "doc-1");
    addAnnotation("ann-1", "doc-1");
    ornate.history.rebase();

    deleteDocument("doc-1");
    ornate.emitSaveEvent({ history: "Delete" });
    expect(byType(ornate, "FILE_URL")).toHaveLength(0);

    for (let round = 0; round < 2; round++) {
      ornate.history.undo();
      const doc = findAny(ornate, "doc-1") as Konva.Group;
      expect(doc.attrs.type).toBe("FILE_URL");
      expect(doc.getClassName()).toBe("Group");
      // The PDF pixels are rebuilt (getURLFunc comes from the registered merge).
      await vi.waitFor(() => expect(doc.findOne(".pdf-content")).toBeTruthy());
      expect(ornate.groups["doc-1"].attrs.type).toBe("GROUP");
      expect(ornate.groups["doc-1"].findOne("#rect-1")).toBeTruthy();
      expect(findAny(ornate, "ann-1")).toBeTruthy();
      expect(ornate.stage.find("#ann-1")).toHaveLength(1);

      ornate.history.redo();
      expect(byType(ornate, "FILE_URL")).toHaveLength(0);
      expect(findAny(ornate, "ann-1")).toBeUndefined();
    }
  });

  it("restores a document without any drawings", async () => {
    addDocument("doc-1");
    ornate.history.rebase();
    deleteDocument("doc-1");
    ornate.emitSaveEvent({ history: "Delete" });

    ornate.history.undo();
    const doc = findAny(ornate, "doc-1") as Konva.Group;
    expect(doc.attrs.type).toBe("FILE_URL");
    await vi.waitFor(() => expect(doc.findOne(".pdf-content")).toBeTruthy());
  });

  it("redoing a document delete removes its diagram annotations but keeps shapes the user linked", () => {
    addDocument("doc-1");
    addAnnotation("ann-1", "doc-1");
    ornate.addShape([
      new Rect({
        id: "ts-1",
        x: 30,
        y: 30,
        width: 10,
        height: 10,
        name: "ts-shape",
        parentFileId: "doc-1",
      }),
      new Rect({
        id: "linked-1",
        x: 50,
        y: 50,
        width: 10,
        height: 10,
        name: "drawing",
        parentFileId: "doc-1",
        parentAssetShapeId: "asset-1",
      }),
      new Rect({
        id: "mine-1",
        x: 70,
        y: 70,
        width: 10,
        height: 10,
        name: "drawing",
        parentFileId: "doc-1",
        userGenerated: true,
      }),
    ]);
    ornate.history.rebase();

    // Only the document and its annotation are deleted (what Delete does).
    findAny(ornate, "ann-1")?.destroy();
    findAny(ornate, "doc-1")?.destroy();
    ornate.emitSaveEvent({ history: "Delete" });

    ornate.history.undo();
    expect(findAny(ornate, "doc-1")).toBeTruthy();
    ornate.history.redo();
    expect(findAny(ornate, "doc-1")).toBeUndefined();
    expect(findAny(ornate, "ann-1")).toBeUndefined();
    for (const id of ["ts-1", "linked-1", "mine-1"]) {
      expect(findAny(ornate, id), id).toBeTruthy();
    }
  });

  it("undoes and redoes splitting a document into pages", async () => {
    addDocument("doc-1");
    addAnnotation("ann-1", "doc-1");
    ornate.history.rebase();

    // What "Split into pages" does: the document is replaced by one document per page.
    ornate.history.refreshMeta();
    deleteDocument("doc-1");
    addDocument("page-1");
    addDocument("page-2", 250);
    ornate.emitSaveEvent({ history: "Split document" });
    expect(ornate.history.getState().undoLabel).toBe("Split document");
    // Annotation rects of the new pages hydrate after the step was recorded.
    addAnnotation("ann-1-shape-page-1", "page-1");

    ornate.history.undo();
    expect(byType(ornate, "FILE_URL").map((n) => n.id())).toEqual(["doc-1"]);
    expect(findAny(ornate, "ann-1-shape-page-1")).toBeUndefined();
    expect(findAny(ornate, "ann-1")).toBeTruthy();

    ornate.history.redo();
    expect(byType(ornate, "FILE_URL").map((n) => n.id())).toEqual(["page-1", "page-2"]);
    expect(findAny(ornate, "doc-1")).toBeUndefined();
    await vi.waitFor(() =>
      expect((findAny(ornate, "page-2") as Konva.Group).findOne(".pdf-content")).toBeTruthy()
    );
  });

  it("undoing a split removes the pages' Blueprint annotation rects but keeps user drawings", async () => {
    let groups: Record<string, string[]> = {};
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => groups,
        updateShapeRuleGroups: (u) => {
          groups = u(groups) ?? {};
        },
      })
    );
    addDocument("doc-1");
    ornate.history.rebase();

    ornate.history.refreshMeta();
    deleteDocument("doc-1");
    addDocument("page-1");
    ornate.emitSaveEvent({ history: "Split document" });

    // Hydrated the way Blueprint creates them: userGenerated, id `<annotation>-shape-<file>`.
    ornate.addShape([
      new Rect({
        id: "page-1-edge-7-shape-page-1",
        x: 10,
        y: 10,
        width: 8,
        height: 8,
        name: "drawing",
        parentFileId: "page-1",
        userGenerated: true,
      }),
    ]);
    ornate.history.scheduleRebase();
    await new Promise((r) => setTimeout(r, 300));

    // The user's own drawing on the page, made in a later step.
    ornate.addShape([
      new Rect({
        id: "mine-1",
        x: 40,
        y: 40,
        width: 10,
        height: 10,
        name: "drawing",
        parentFileId: "page-1",
        userGenerated: true,
      }),
    ]);
    ornate.emitSaveEvent({ history: "Draw" });

    // Undoing the drawing does not take the hydrated rect with it.
    ornate.history.undo();
    expect(findAny(ornate, "mine-1")).toBeUndefined();
    expect(findAny(ornate, "page-1-edge-7-shape-page-1")).toBeTruthy();

    ornate.history.undo();
    expect(byType(ornate, "FILE_URL").map((n) => n.id())).toEqual(["doc-1"]);
    expect(findAny(ornate, "page-1-edge-7-shape-page-1")).toBeUndefined();
  });

  it("restores the pages' rule groups when a split is redone", () => {
    // Blueprint state outside the canvas, read/written the way BlueprintPage does.
    let groups: Record<string, string[]> = { "doc-1": ["g1"] };
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => groups,
        updateShapeRuleGroups: (u) => {
          groups = u(groups) ?? {};
        },
      })
    );
    addDocument("doc-1");
    ornate.history.rebase();

    ornate.history.refreshMeta();
    deleteDocument("doc-1");
    addDocument("page-1");
    addDocument("page-2", 250);
    // The explodePages handler migrates the groups synchronously, before the step is recorded.
    groups = { "page-1": ["g1"], "page-2": ["g1"] };
    ornate.emitSaveEvent({ history: "Split document" });

    ornate.history.undo();
    expect(groups).toEqual({ "doc-1": ["g1"] });
    ornate.history.redo();
    expect(groups).toEqual({ "page-1": ["g1"], "page-2": ["g1"] });
  });

  it("migrates a legacy wrapper that shares the document id when loading", () => {
    ornate.load([
      {
        className: "Group",
        attrs: { id: "doc-1", type: "GROUP" },
        children: [
          {
            className: "Rect",
            attrs: { id: "r", type: "RECT", groupId: "doc-1", width: 5, height: 5 },
            children: [],
          },
        ],
      } as never,
    ]);
    const wrapper = ornate.groups["doc-1"];
    expect(wrapper).toBeTruthy();
    expect(wrapper.id()).toBe("drawings-doc-1");
    expect(wrapper.attrs.wrapsFileId).toBe("doc-1");
    expect(wrapper.findOne("#r")).toBeTruthy();
  });
  it("re-measures the selection box after undo and when a selected PDF finishes loading", async () => {
    addDocument("doc-1");
    ornate.history.rebase();
    deleteDocument("doc-1");
    ornate.emitSaveEvent({ history: "Delete" });

    const forceUpdate = vi.spyOn(ornate.transformer, "forceUpdate");
    ornate.history.undo();
    expect(forceUpdate).toHaveBeenCalled();

    const doc = findAny(ornate, "doc-1") as Konva.Group;
    await vi.waitFor(() => expect(doc.findOne(".pdf-content")).toBeTruthy());
    expect(ornate.transformer.nodes()).toContain(doc);

    forceUpdate.mockClear();
    ornate.stage.fire("fileUrlRasterReady");
    expect(forceUpdate).toHaveBeenCalledTimes(1);

    ornate.transformer.setSelectedNodes([]);
    forceUpdate.mockClear();
    ornate.stage.fire("fileUrlRasterReady");
    expect(forceUpdate).not.toHaveBeenCalled();
  });

  it("carries uncommitted linked rects when undoing/redoing a document move", () => {
    addDocument("doc-move", 100);
    ornate.history.rebase();

    // Document moves +50
    const doc = findAny(ornate, "doc-move") as Konva.Group;
    doc.x(150);
    ornate.emitSaveEvent({ history: "Move" });

    // Now add a linked rect after the move (not committed, e.g. late hydration)
    addAnnotation("ann-late", "doc-move");
    const ann = findAny(ornate, "ann-late") as Konva.Rect;
    ann.x(160); // positioned relative to doc at 150

    // Undo the document move (from 150 back to 100)
    ornate.history.undo();
    expect(doc.x()).toBe(100);
    // Linked rect should cascade by -50
    expect(ann.x()).toBe(110);

    // Redo document move (from 100 to 150)
    ornate.history.redo();
    expect(doc.x()).toBe(150);
    expect(ann.x()).toBe(160);
  });

  it("does not move a linked rect twice if it was already in the diff", () => {
    addDocument("doc-move-2", 100);
    addAnnotation("ann-in-diff", "doc-move-2");
    const doc = findAny(ornate, "doc-move-2") as Konva.Group;
    const ann = findAny(ornate, "ann-in-diff") as Konva.Rect;
    ann.x(110);
    ornate.history.rebase();

    // Both document and rect are moved and committed together in diff
    doc.x(150);
    ann.x(160);
    ornate.emitSaveEvent({ history: "Move" });

    ornate.history.undo();
    expect(doc.x()).toBe(100);
    expect(ann.x()).toBe(110);

    ornate.history.redo();
    expect(doc.x()).toBe(150);
    expect(ann.x()).toBe(160);
  });
});
