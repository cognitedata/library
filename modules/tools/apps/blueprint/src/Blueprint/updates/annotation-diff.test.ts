import { diagramAnnotationBoundsOnSheet } from "@/Blueprint/utils/annotation-canvas";
import type { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  ANNOTATION_MOVE_TOLERANCE,
  type SheetAnnotationDiff,
  annotationDiffGroups,
  annotationRowKeys,
  canvasNodeIds,
  diffSheetAnnotations,
  filterAnnotationDiff,
  indexDiagramBoxesBySheet,
  isEmptyAnnotationDiff,
} from "./annotation-diff";
import {
  type TestAnnotation,
  addTestSheet,
  annotationFor,
  createTestCanvas,
  hydrateTestBox,
} from "./test-fixtures";

describe("diffSheetAnnotations", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("annotation-diff-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const diffFor = (
    sheet: Konva.Group,
    cdf: TestAnnotation[],
    suppressed: string[] = []
  ): SheetAnnotationDiff =>
    diffSheetAnnotations({
      sheet,
      annotations: cdf.map((input) => annotationFor(sheet.id(), input)),
      boxes: indexDiagramBoxesBySheet(ornate.layers.main).get(sheet.id()) ?? [],
      suppressed: new Set(suppressed),
      canvasIds: canvasNodeIds(ornate.layers.main),
    });

  const edgesOf = (diff: SheetAnnotationDiff) => ({
    added: diff.added.map((a) => a.id),
    removed: diff.removed.map((b) => b.id),
    assetChanged: diff.assetChanged.map(({ box }) => box.id),
    moved: diff.moved.map(({ box }) => box.id),
  });

  it("finds nothing when the boxes match CDF", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1" });
    hydrateTestBox(ornate, sheet, { edge: "e2", x: 0.5 });
    const diff = diffFor(sheet, [{ edge: "e1" }, { edge: "e2", x: 0.5 }]);
    expect(isEmptyAnnotationDiff(diff)).toBe(true);
  });

  it("reports annotations CDF added and boxes whose annotation is gone or rejected", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.3 });
    hydrateTestBox(ornate, sheet, { edge: "rejected", x: 0.6 });
    const diff = diffFor(sheet, [
      { edge: "e1" },
      { edge: "rejected", x: 0.6, status: "rejected" },
      { edge: "new", x: 0.8 },
      { edge: "suggested", x: 0.2, status: "suggested" },
    ]);
    expect(edgesOf(diff)).toEqual({
      added: ["sheet-a-new", "sheet-a-suggested"],
      removed: ["sheet-a-gone-shape-sheet-a", "sheet-a-rejected-shape-sheet-a"],
      assetChanged: [],
      moved: [],
    });
  });

  it("only adds what hydration would add: approved or suggested asset annotations", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    const diff = diffFor(sheet, [
      { edge: "rejected", status: "rejected" },
      { edge: "ts", resourceType: "TimeSeries" },
      { edge: "unknown", resourceType: "Unknown" },
      { edge: "asset" },
    ]);
    expect(edgesOf(diff).added).toEqual(["sheet-a-asset"]);
  });

  it("never re-adds an annotation the user removed (tombstones in either id format)", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    const diff = diffFor(
      sheet,
      [{ edge: "hidden" }, { edge: "hidden-legacy" }, { edge: "visible" }],
      ["hidden", "sheet-a-hidden-legacy"]
    );
    expect(edgesOf(diff).added).toEqual(["sheet-a-visible"]);
  });

  it("does not add an annotation whose box already exists under a legacy id", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    ornate.addShape([
      new Rect({
        id: "sheet-a-sheet-a-old-shape-sheet-a",
        name: "drawing",
        parentFileId: "sheet-a",
        x: 100,
        y: 80,
        width: 50,
        height: 16,
      }),
    ]);
    expect(edgesOf(diffFor(sheet, [{ edge: "old" }])).added).toEqual([]);
  });

  it("reports a box whose annotation links another asset node now (external id or space)", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1", asset: "P-101" });
    hydrateTestBox(ornate, sheet, { edge: "e2", asset: "P-102", x: 0.4 });
    hydrateTestBox(ornate, sheet, { edge: "e3", asset: "P-103", x: 0.7 });
    const diff = diffFor(sheet, [
      { edge: "e1", asset: "P-101A" },
      { edge: "e2", asset: "P-102", x: 0.4, assetSpace: "other_space" },
      { edge: "e3", asset: "P-103", x: 0.7, text: "Renamed pump" },
    ]);
    expect(edgesOf(diff).assetChanged).toEqual([
      "sheet-a-e1-shape-sheet-a",
      "sheet-a-e2-shape-sheet-a",
    ]);
    expect(diff.assetChanged[0].box).toEqual({
      id: "sheet-a-e1-shape-sheet-a",
      name: "Name of P-101",
      assetExternalId: "P-101",
      assetSpace: "sp_assets",
      rect: expect.objectContaining({ width: expect.any(Number), height: expect.any(Number) }),
    });
  });

  it("reports a move when CDF's bbox moved beyond the tolerance, relative to the page", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", x: 200, y: 50, scale: 0.5 });
    hydrateTestBox(ornate, sheet, { edge: "still" });
    hydrateTestBox(ornate, sheet, { edge: "jitter", x: 0.4 });
    hydrateTestBox(ornate, sheet, { edge: "moved", x: 0.7 });
    hydrateTestBox(ornate, sheet, { edge: "resized", y: 0.5 });
    const below = ANNOTATION_MOVE_TOLERANCE / 2;
    const above = ANNOTATION_MOVE_TOLERANCE * 3;
    const diff = diffFor(sheet, [
      { edge: "still" },
      { edge: "jitter", x: 0.4 + below },
      { edge: "moved", x: 0.7 + above },
      { edge: "resized", y: 0.5, height: 0.02 + above },
    ]);
    expect(edgesOf(diff).moved).toEqual([
      "sheet-a-moved-shape-sheet-a",
      "sheet-a-resized-shape-sheet-a",
    ]);
  });

  it("never reports where the user put a box: nudged, resized or rotated boxes CDF didn't move", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "nudged" }).x(500);
    hydrateTestBox(ornate, sheet, { edge: "resized", x: 0.4 }).width(300);
    hydrateTestBox(ornate, sheet, { edge: "rotated", x: 0.7 }).rotation(15);
    hydrateTestBox(ornate, sheet, { edge: "legacy", y: 0.5 }, { legacy: true }).y(10);
    const diff = diffFor(sheet, [
      { edge: "nudged" },
      { edge: "resized", x: 0.4 },
      { edge: "rotated", x: 0.7 },
      { edge: "legacy", y: 0.5 },
    ]);
    expect(isEmptyAnnotationDiff(diff)).toBe(true);
  });

  it("still reports CDF's move of a box the user nudged", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "nudged" }).x(500);
    expect(edgesOf(diffFor(sheet, [{ edge: "nudged", x: 0.3 }])).moved).toEqual([
      "sheet-a-nudged-shape-sheet-a",
    ]);
  });

  it("never reports a move for a box saved before the record existed", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "legacy" }, { legacy: true });
    const diff = diffFor(sheet, [{ edge: "legacy", x: 0.6, y: 0.6, width: 0.2 }]);
    expect(isEmptyAnnotationDiff(diff)).toBe(true);
  });

  it("never reports the user's own re-link, or a box that already shows CDF's link", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    const relinked = hydrateTestBox(ornate, sheet, { edge: "relinked", asset: "P-1" });
    relinked.setAttrs({ coreAssetExternalId: "X-9", coreAssetName: "Chosen by the user" });
    const unlinked = hydrateTestBox(ornate, sheet, { edge: "unlinked", x: 0.4, asset: "P-2" });
    unlinked.setAttr("coreAssetExternalId", undefined);
    const current = hydrateTestBox(ornate, sheet, { edge: "current", x: 0.7, asset: "P-3" });
    current.setAttr("coreAssetExternalId", "P-3A");
    const diff = diffFor(sheet, [
      { edge: "relinked", asset: "P-1" },
      { edge: "unlinked", x: 0.4, asset: "P-2" },
      { edge: "current", x: 0.7, asset: "P-3A" },
    ]);
    expect(isEmptyAnnotationDiff(diff)).toBe(true);
  });

  it("reports CDF's re-link of a box even when the user had re-linked it, showing what goes", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1", asset: "P-1" }).setAttr(
      "coreAssetExternalId",
      "X-9"
    );
    const diff = diffFor(sheet, [{ edge: "e1", asset: "P-1A", text: "Pump 1A" }]);
    expect(edgesOf(diff).assetChanged).toEqual(["sheet-a-e1-shape-sheet-a"]);
    expect(annotationDiffGroups(diff, "sheet-a")[0].rows[0]).toMatchObject({
      title: "Pump 1A",
      detail: "P-1A (was X-9)",
    });
  });

  it("never reports an asset change for a box saved before the record existed", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "legacy", asset: "P-1" }, { legacy: true });
    expect(isEmptyAnnotationDiff(diffFor(sheet, [{ edge: "legacy", asset: "P-2" }]))).toBe(true);
  });

  it("ignores shapes users drew or linked themselves", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    ornate.addShape([
      // A drawing on the sheet, linked by the user to an asset that is gone from CDF.
      new Rect({
        id: "user-drawing",
        name: "drawing",
        parentFileId: "sheet-a",
        coreAssetExternalId: "asset-gone",
        userGenerated: true,
      }),
      // A time series shape on an annotation box.
      new Rect({
        id: "ts-chip",
        name: "drawing",
        parentFileId: "sheet-a",
        parentAssetShapeId: "sheet-a-gone-shape-sheet-a",
        coreTimeseriesExternalId: "ts-1",
      }),
      // A plain shape that only looks like an annotation id.
      new Rect({ id: "sheet-a-x-shape-sheet-a", name: "rect" }),
    ]);
    const boxes = indexDiagramBoxesBySheet(ornate.layers.main).get("sheet-a") ?? [];
    expect(boxes).toEqual([]);
    expect(isEmptyAnnotationDiff(diffFor(sheet, []))).toBe(true);
  });

  it("matches a box whose id carries another page's sheet id (pages split by 1.0.x)", () => {
    // Seen in the field: every box read as "Removed" (1723 rows; Accept all would delete them).
    const page7 = "0532288c-6063-47f0-a848-fe181c9deaf2";
    const page4 = "c0b52512-03d2-4ac8-8a7f-e5f89fa54b1c";
    addTestSheet(ornate, { id: page7, split: true, pageNumber: 7 });
    const sheet = addTestSheet(ornate, { id: page4, split: true, pageNumber: 4, x: 1200 });
    ornate.addShape([
      new Rect({
        id: `${page7}-imported.pdf:asset_1:P-1:abc-shape-${page4}`,
        name: "drawing",
        parentFileId: page4,
        x: 1300,
        y: 80,
        width: 50,
        height: 16,
      }),
    ]);
    const diff = diffFor(sheet, [{ edge: "imported.pdf:asset_1:P-1:abc", page: 4 }]);
    expect(edgesOf(diff)).toMatchObject({ added: [], removed: [] });
  });

  it("checks each page of a split document against its own page", () => {
    const page1 = addTestSheet(ornate, { id: "page-1", split: true, pageNumber: 1 });
    const page2 = addTestSheet(ornate, { id: "page-2", split: true, pageNumber: 2, x: 1200 });
    hydrateTestBox(ornate, page1, { edge: "p1-kept" });
    hydrateTestBox(ornate, page2, { edge: "p2-gone", page: 2 });
    const cdf: TestAnnotation[] = [
      { edge: "p1-kept" },
      { edge: "p1-new", x: 0.5 },
      { edge: "p2-new", page: 2, x: 0.5 },
    ];
    expect(edgesOf(diffFor(page1, cdf))).toEqual({
      added: ["page-1-p1-new"],
      removed: [],
      assetChanged: [],
      moved: [],
    });
    expect(edgesOf(diffFor(page2, cdf))).toEqual({
      added: ["page-2-p2-new"],
      removed: ["page-2-p2-gone-shape-page-2"],
      assetChanged: [],
      moved: [],
    });
  });

  it("leaves boxes alone whose annotation is on another page or no longer links an asset", () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "paged" });
    hydrateTestBox(ornate, sheet, { edge: "ts", x: 0.5 });
    const diff = diffFor(sheet, [
      { edge: "paged", page: 2, asset: "other", x: 0.9 },
      { edge: "ts", resourceType: "TimeSeries", x: 0.9 },
    ]);
    expect(isEmptyAnnotationDiff(diff)).toBe(true);
  });
});

describe("annotationDiffGroups", () => {
  const annotation = (edge: string, asset: string, text?: string) =>
    annotationFor("sheet-a", { edge, asset, text });

  it("lists the non-empty categories in order with readable rows", () => {
    const groups = annotationDiffGroups(
      {
        added: [annotation("e2", "P-2", "Pump 2"), annotation("e1", "P-1", "")],
        removed: [{ id: "box-9", name: "", assetExternalId: "V-9" }],
        assetChanged: [
          {
            box: { id: "box-3", name: "Old", assetExternalId: "P-3" },
            annotation: annotation("e3", "P-3A", "Pump 3A"),
          },
          {
            box: { id: "box-4", name: "Same", assetExternalId: "P-4", assetSpace: "old_space" },
            annotation: annotation("e4", "P-4", "Pump 4"),
          },
        ],
        moved: [],
      },
      "sheet-a"
    );
    expect(groups.map((group) => [group.id, group.label, group.rows.length])).toEqual([
      ["added", "Added", 2],
      ["removed", "Removed", 1],
      ["assetChanged", "Asset changed", 2],
    ]);
    expect(groups[0].rows).toEqual([
      { key: "e1:P-1", kind: "added", title: "P-1", detail: "P-1" },
      { key: "e2:P-2", kind: "added", title: "Pump 2", detail: "P-2" },
    ]);
    expect(groups[1].rows).toEqual([
      { key: "box-9", kind: "removed", title: "V-9", detail: "V-9" },
    ]);
    expect(groups[2].rows).toEqual([
      {
        key: "box-3:sp_assets:P-3A",
        kind: "assetChanged",
        tagChange: { from: "Old", to: "Pump 3A" },
        title: "Pump 3A",
        detail: "P-3A (was P-3)",
      },
      {
        key: "box-4:sp_assets:P-4",
        kind: "assetChanged",
        tagChange: { from: "Same", to: "Pump 4" },
        title: "Pump 4",
        detail: "P-4 (space changed from old_space to sp_assets)",
      },
    ]);
  });

  it("names a move by its box and the new position, so another move is a new change", () => {
    const moved = (x: number) =>
      annotationDiffGroups(
        {
          added: [],
          removed: [],
          assetChanged: [],
          moved: [
            {
              box: { id: "box-1", name: "Pump", assetExternalId: "P-1" },
              annotation: annotationFor("sheet-a", { edge: "e1", asset: "P-1", x }),
            },
          ],
        },
        "sheet-a"
      )[0].rows[0].key;
    expect(moved(0.2)).toBe(moved(0.2));
    expect(moved(0.2)).not.toBe(moved(0.3));
  });
});

describe("annotation rows with geometry", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("annotation-rows-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const setUp = () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", x: 100, y: 50, scale: 0.8 });
    const gone = hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.1 });
    const relinked = hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.3, asset: "P-1" });
    const moved = hydrateTestBox(ornate, sheet, { edge: "moved", x: 0.5 });
    const cdf: TestAnnotation[] = [
      { edge: "relinked", x: 0.3, asset: "P-1A", text: "Pump 1A" },
      { edge: "moved", x: 0.6, y: 0.3 },
      { edge: "new", x: 0.8, y: 0.5 },
    ];
    const diff = diffSheetAnnotations({
      sheet,
      annotations: cdf.map((input) => annotationFor(sheet.id(), input)),
      boxes: indexDiagramBoxesBySheet(ornate.layers.main).get(sheet.id()) ?? [],
      suppressed: new Set(),
      canvasIds: canvasNodeIds(ornate.layers.main),
    });
    return { sheet, gone, relinked, moved, diff };
  };

  const rectOf = (node: Konva.Node) => {
    const { x, y, width, height } = node.getClientRect({ relativeTo: ornate.layers.main });
    return { x, y, width, height };
  };

  it("places each kind where its box is now, where it will go, or both", () => {
    const { sheet, gone, relinked, moved, diff } = setUp();

    const rows = annotationDiffGroups(diff, sheet.id(), {
      sheet,
      mainLayer: ornate.layers.main,
    }).flatMap((group) => group.rows);

    const byKind = (kind: string) => rows.find((row) => row.kind === kind);
    expect(byKind("removed")).toMatchObject({ before: rectOf(gone) });
    expect(byKind("removed")?.after).toBeUndefined();
    expect(byKind("assetChanged")).toMatchObject({ before: rectOf(relinked) });
    expect(byKind("moved")).toMatchObject({ before: rectOf(moved) });
    expect(byKind("moved")?.after).toEqual(
      diagramAnnotationBoundsOnSheet(
        sheet,
        annotationFor("sheet-a", { edge: "moved", x: 0.6, y: 0.3 }),
        ornate.layers.main
      )
    );
    expect(byKind("added")?.after).toEqual(
      diagramAnnotationBoundsOnSheet(
        sheet,
        annotationFor("sheet-a", { edge: "new", x: 0.8, y: 0.5 }),
        ornate.layers.main
      )
    );
    expect(byKind("added")?.before).toBeUndefined();
  });

  it("blocks the changes to locked boxes and marks rows that follow another change", () => {
    const { sheet, gone, diff } = setUp();

    const rows = annotationDiffGroups(diff, sheet.id(), {
      sheet,
      mainLayer: ornate.layers.main,
      lockedIds: new Set([gone.id()]),
      lockedReason: "Locked",
      dependsOn: "v2",
    }).flatMap((group) => group.rows);

    expect(rows.filter((row) => row.blocked).map((row) => [row.kind, row.blocked])).toEqual([
      ["removed", "Locked"],
    ]);
    expect(rows.every((row) => row.dependsOn === "v2")).toBe(true);
  });

  it("leaves out the geometry when there is no sheet to place the boxes on", () => {
    const { sheet, diff } = setUp();

    const rows = annotationDiffGroups(diff, sheet.id()).flatMap((group) => group.rows);

    expect(rows.find((row) => row.kind === "added")?.after).toBeUndefined();
  });
});

describe("filterAnnotationDiff", () => {
  const annotation = (edge: string, asset = "P-1") => annotationFor("sheet-a", { edge, asset });
  const diff: SheetAnnotationDiff = {
    added: [annotation("e1"), annotation("e2")],
    removed: [
      { id: "box-1", name: "", assetExternalId: "A" },
      { id: "box-2", name: "", assetExternalId: "B" },
    ],
    assetChanged: [
      { box: { id: "box-3", name: "", assetExternalId: "C" }, annotation: annotation("e3", "C2") },
    ],
    moved: [
      { box: { id: "box-4", name: "", assetExternalId: "D" }, annotation: annotation("e4", "D") },
    ],
  };

  it("keeps everything without keys", () => {
    expect(filterAnnotationDiff(diff, "sheet-a")).toBe(diff);
  });

  it("keeps only the rows whose keys were accepted, using the keys the rows are listed with", () => {
    const groups = annotationDiffGroups(diff, "sheet-a");
    const keyOf = (groupId: string, index: number) =>
      groups.find((group) => group.id === groupId)?.rows[index].key ?? "";
    const accepted = new Set([
      keyOf("added", 0),
      keyOf("removed", 1),
      keyOf("assetChanged", 0),
      keyOf("moved", 0),
    ]);

    const kept = filterAnnotationDiff(diff, "sheet-a", accepted);

    expect(kept.added).toEqual([diff.added[0]]);
    expect(kept.removed).toEqual([diff.removed[1]]);
    expect(kept.assetChanged).toEqual(diff.assetChanged);
    expect(kept.moved).toEqual(diff.moved);
  });

  it("keeps nothing when no key was accepted", () => {
    expect(isEmptyAnnotationDiff(filterAnnotationDiff(diff, "sheet-a", new Set()))).toBe(true);
  });

  it("defines each key once: the rows' keys are the filter's keys", () => {
    const [group] = annotationDiffGroups(
      { added: [annotation("e1")], removed: [], assetChanged: [], moved: [] },
      "sheet-a"
    );
    expect(group.rows[0].key).toBe(annotationRowKeys.added(annotation("e1"), "sheet-a"));
  });
});
