/**
 * REGRESSION: applying annotation updates must stick.
 *
 * Saved annotation boxes are never re-fetched on load (the load skips the CDF annotation read once
 * a blueprint has saved boxes), so whatever "Apply updates" leaves on the canvas is what the
 * blueprint shows from then on. It must save completely (many removed boxes included) and come
 * back unchanged after a reload, with nothing left to update.
 */
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// PDF rasterizer requires canvas/worker; stubbed so reloaded sheets mount their page content.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn(),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { buildCanvasShapeDmsExternalId } from "@/Blueprint/service/blueprint-dms-external-ids";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { ANNOTATION_ASSET_ATTR, ANNOTATION_BOX_ATTR } from "@/Blueprint/updates/annotation-record";
import { createAnnotationUpdateSource } from "@/Blueprint/updates/annotation-source";
import {
  applyBlueprintUpdates,
  checkBlueprintUpdates,
  updateRowEntries,
} from "@/Blueprint/updates/blueprint-updates";
import {
  type TestAnnotation,
  addTestSheet,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "@/Blueprint/updates/test-fixtures";
import type { BlueprintUpdateSource } from "@/Blueprint/updates/types";
import { checkExportComplete } from "@/Blueprint/utils/export-guard";
import { fileUrlNodeHasPdfContent } from "@/ornate/file-url-hydration";
import { CogniteOrnate, type OrnateExport, flattenOrnateExport } from "@/ornate/ornate";
import { isFileUrlLoadInFlight } from "@/ornate/shapes/file-url/file-url";
import { pdfToImage } from "@/ornate/shapes/file-url/pdf-to-image";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { BLUEPRINT_SPACE, CANVAS_SHAPE_VIEW } from "@/utils/cdf/blueprint-views";

const FILE = "068-195-0406_Rev5.pdf";
const BLUEPRINT_ID = "bp-annotation-updates";

const update = async (
  ornate: CogniteOrnate,
  source: BlueprintUpdateSource,
  blueprint: BlueprintDefinition
) => {
  const report = await checkBlueprintUpdates([source], {
    ornate,
    blueprint,
    signal: new AbortController().signal,
  });
  let current = blueprint;
  const result = applyBlueprintUpdates({
    ornate,
    sheets: report.sheets,
    sources: [source],
    getBlueprint: () => current,
    commitBlueprint: (next) => {
      current = next(current);
    },
  });
  return { result, blueprint: current };
};

describe("applied annotation updates", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.mocked(pdfToImage).mockResolvedValue({
      image: Object.assign(new Image(), { width: 100, height: 100 }),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    });
    ornate = createTestCanvas("annotation-updates-regression-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.clearAllMocks();
  });

  /** A new canvas loaded from `saved`, once every sheet has its page content again. */
  const reload = async (saved: OrnateExport) => {
    ornate.destroy();
    mountOrnateContainer("annotation-updates-reload-host");
    ornate = new CogniteOrnate({ container: "#annotation-updates-reload-host" });
    ornate.registerFileUrlExplodeMerge({
      getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
    });
    ornate.load(structuredClone(saved), { fileUrl: ornate.getFileUrlExplodeMerge() });
    const sheets = ornate.layers.main.find(
      (node: { attrs: { type?: unknown } }) => node.attrs.type === "FILE_URL"
    );
    await vi.waitFor(() => {
      for (const sheet of sheets) {
        expect(fileUrlNodeHasPdfContent(sheet)).toBe(true);
        expect(isFileUrlLoadInFlight(sheet)).toBe(false);
      }
    });
    ornate.history.rebase();
  };

  const recordsOf = (id: string) => {
    const box = ornate.stage.findOne(`#${id}`);
    return { box: box?.getAttr(ANNOTATION_BOX_ATTR), asset: box?.getAttr(ANNOTATION_ASSET_ATTR) };
  };

  it("come back unchanged after a reload, with nothing left to update", async () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE, x: 40, y: 30, scale: 0.75 });
    sheet.setAttr("suppressedDiagramAnnotationIds", ["hidden"]);
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.3 });
    hydrateTestBox(ornate, sheet, { edge: "moved", x: 0.5 });
    hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.7, asset: "P-1" });
    ornate.history.rebase();
    const cdf: TestAnnotation[] = [
      { edge: "kept" },
      { edge: "moved", x: 0.55, y: 0.3 },
      { edge: "relinked", x: 0.7, asset: "P-1A" },
      { edge: "new", x: 0.2, y: 0.7 },
      { edge: "hidden", x: 0.9, y: 0.9 },
    ];
    const source = createAnnotationUpdateSource(fakeCdfReads({ [FILE]: cdf }));
    const blueprint = makeBlueprintDefinition({ externalId: BLUEPRINT_ID });

    const { result } = await update(ornate, source, blueprint);
    expect(result).toMatchObject({ recorded: true, sheetCount: 1 });
    const applied = boxIdsOf(ornate, "sheet-a");
    const saved: OrnateExport = structuredClone(ornate.export());

    await reload(saved);

    expect(boxIdsOf(ornate, "sheet-a")).toEqual(applied);
    expect(boxIdsOf(ornate, "sheet-a")).not.toContain("sheet-a-hidden-shape-sheet-a");
    expect(
      ornate.stage.findOne("#sheet-a-relinked-shape-sheet-a")?.getAttr("coreAssetExternalId")
    ).toBe("P-1A");
    // The records of what CDF said last come back too.
    expect(recordsOf("sheet-a-moved-shape-sheet-a").box).toEqual([0.55, 0.3, 0.05, 0.02]);
    expect(recordsOf("sheet-a-relinked-shape-sheet-a").asset).toEqual({
      space: "sp_assets",
      externalId: "P-1A",
    });
    expect(recordsOf("sheet-a-new-shape-sheet-a").box).toEqual([0.2, 0.7, 0.05, 0.02]);
    const recheck = await checkBlueprintUpdates([source], {
      ornate,
      blueprint: { ...blueprint, ornateShapes: saved },
      signal: new AbortController().signal,
    });
    expect(recheck.sheets).toEqual([]);
  });

  it("accepting some changes sticks through a reload and leaves the others to be found again", async () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.3 });
    hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.7, asset: "P-1" });
    ornate.history.rebase();
    const source = createAnnotationUpdateSource(
      fakeCdfReads({
        [FILE]: [
          { edge: "kept" },
          { edge: "relinked", x: 0.7, asset: "P-1A" },
          { edge: "new", x: 0.2, y: 0.7 },
        ],
      })
    );
    const blueprint = makeBlueprintDefinition({ externalId: BLUEPRINT_ID });
    const report = await checkBlueprintUpdates([source], {
      ornate,
      blueprint,
      signal: new AbortController().signal,
    });
    const rows = updateRowEntries(report.sheets);
    expect(rows.map((entry) => entry.row.kind).sort()).toEqual([
      "added",
      "assetChanged",
      "removed",
    ]);

    // Only the added annotation and the removal are accepted.
    const accepted = new Set(
      rows.filter((entry) => entry.row.kind !== "assetChanged").map((entry) => entry.id)
    );
    const result = applyBlueprintUpdates({
      ornate,
      sheets: report.sheets,
      accepted,
      sources: [source],
      getBlueprint: () => blueprint,
      commitBlueprint: () => {},
    });
    expect(result).toMatchObject({ recorded: true, sheetCount: 1 });
    const saved: OrnateExport = structuredClone(ornate.export());

    await reload(saved);

    expect(boxIdsOf(ornate, "sheet-a")).toEqual([
      "sheet-a-kept-shape-sheet-a",
      "sheet-a-new-shape-sheet-a",
      "sheet-a-relinked-shape-sheet-a",
    ]);
    const recheck = await checkBlueprintUpdates([source], {
      ornate,
      blueprint: { ...blueprint, ornateShapes: saved },
      signal: new AbortController().signal,
    });
    expect(updateRowEntries(recheck.sheets).map((entry) => entry.row.kind)).toEqual([
      "assetChanged",
    ]);
  });

  it("save completely: every removed box is deleted from DMS without a partial-export guard holding it back", async () => {
    // Over 50 shapes, so the save's "export looks incomplete" checks are in play.
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    const cdf: TestAnnotation[] = [];
    for (let i = 0; i < 60; i++) {
      const input = { edge: `e${i}`, x: (i % 10) / 10, y: Math.floor(i / 10) / 10 };
      hydrateTestBox(ornate, sheet, input);
      if (i < 10) cdf.push(input);
    }
    ornate.history.rebase();
    const before = structuredClone(ornate.export());

    // DMS as the service sees it: the shapes it saved, minus what it deleted since.
    const client = createMockCogniteClient();
    const stored = new Map<string, string>();
    for (const shape of flattenOrnateExport(before)) {
      const id = String(shape.attrs?.id);
      stored.set(await buildCanvasShapeDmsExternalId(BLUEPRINT_ID, id), id);
    }
    const deleted = new Set<string>();
    vi.spyOn(client.instances, "query").mockRejectedValue(new Error("query unavailable"));
    vi.spyOn(client.instances, "list").mockImplementation(async (request) => {
      const view = request.sources?.[0]?.source;
      const isShapeList =
        request.instanceType === "node" &&
        view !== undefined &&
        "externalId" in view &&
        view.externalId === CANVAS_SHAPE_VIEW.externalId;
      if (!isShapeList) return { items: [] } as never;
      const items = [...stored.keys()]
        .filter((externalId) => !deleted.has(externalId))
        .map((externalId) => ({ space: BLUEPRINT_SPACE, externalId }));
      return { items } as never;
    });
    vi.spyOn(client.instances, "delete").mockImplementation(async (items) => {
      for (const item of items) deleted.add(item.externalId);
      return {} as never;
    });
    const service = new BlueprintDMSService(client, {
      email: "test@example.com",
      uid: "test-user-uid",
      cdfUserExternalId: "test-cdf-user",
      role: "editor",
    });
    const blueprint = makeBlueprintDefinition({
      externalId: BLUEPRINT_ID,
      ornateShapes: before,
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
    await service.save(blueprint, { forceFullSave: true });
    expect(deleted.size).toBe(0);

    const source = createAnnotationUpdateSource(fakeCdfReads({ [FILE]: cdf }));
    const { result } = await update(ornate, source, blueprint);
    expect(result.removedKeys).toHaveLength(50);
    const after = structuredClone(ornate.export());

    // The page's own guard: removals backed by an undo step are the user's, not a partial export.
    const guard = (canUndo: boolean) =>
      checkExportComplete({
        externalId: BLUEPRINT_ID,
        exportedShapes: after,
        exportFailedCount: 0,
        base: { ...blueprint, ornateShapes: after },
        lastSaved: blueprint,
        canvasLoadSettled: true,
        canUndo,
        ruleLoadComplete: true,
      });
    expect(ornate.history.canUndo).toBe(true);
    expect(guard(true)).toEqual({ ok: true });
    expect(guard(false)).toMatchObject({ ok: false, kind: "incomplete-count" });

    // Applying the update is an undo step, which the page reports as a user edit.
    service.markUserEdit(BLUEPRINT_ID);
    await expect(
      service.save({ ...blueprint, ornateShapes: after }, { forceFullSave: true })
    ).resolves.toBeDefined();

    const removedDmsIds = await Promise.all(
      result.removedKeys.map((key) => buildCanvasShapeDmsExternalId(BLUEPRINT_ID, key))
    );
    expect([...deleted].sort()).toEqual(removedDmsIds.sort());
  });

  it("keep their record through a save to DMS and a load from it", async () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    hydrateTestBox(ornate, sheet, { edge: "moved", x: 0.5, asset: "P-1" });
    ornate.history.rebase();
    const source = createAnnotationUpdateSource(
      fakeCdfReads({ [FILE]: [{ edge: "moved", x: 0.52, y: 0.4, asset: "P-1A" }] })
    );
    const blueprint = makeBlueprintDefinition({
      externalId: BLUEPRINT_ID,
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });
    await update(ornate, source, blueprint);
    const exported = structuredClone(ornate.export());

    // DMS: what the save writes is what the load reads back.
    const client = createMockCogniteClient();
    const nodes = new Map<string, ReturnType<typeof storedNode>>();
    const storedNode = (item: {
      externalId: string;
      space: string;
      sources?: {
        source: { space: string; externalId: string; version?: string };
        properties?: unknown;
      }[];
    }) => ({
      instanceType: "node" as const,
      externalId: item.externalId,
      space: item.space,
      createdTime: 1,
      lastUpdatedTime: 1,
      view: item.sources?.[0]?.source.externalId,
      properties: Object.fromEntries(
        (item.sources ?? []).map(({ source, properties }) => [
          source.space,
          { [`${source.externalId}/${source.version}`]: properties },
        ])
      ),
    });
    vi.spyOn(client.instances, "upsert").mockImplementation(async ({ items }) => {
      for (const item of items) {
        if (item.instanceType === "node") nodes.set(item.externalId, storedNode(item));
      }
      return { items: [] } as never;
    });
    vi.spyOn(client.instances, "query").mockRejectedValue(new Error("query unavailable"));
    vi.spyOn(client.instances, "retrieve").mockImplementation(
      async ({ items }) =>
        ({
          items: items.flatMap((item) => nodes.get(item.externalId) ?? []),
        }) as never
    );
    vi.spyOn(client.instances, "list").mockImplementation(async (request) => {
      const view = request.sources?.[0]?.source;
      const viewId = view && "externalId" in view ? view.externalId : undefined;
      if (request.instanceType !== "node" || viewId !== CANVAS_SHAPE_VIEW.externalId) {
        return { items: [] } as never;
      }
      return { items: [...nodes.values()].filter((node) => node.view === viewId) } as never;
    });
    const service = new BlueprintDMSService(client, {
      email: "test@example.com",
      uid: "test-user-uid",
      cdfUserExternalId: "test-cdf-user",
      role: "editor",
    });

    await service.save({ ...blueprint, ornateShapes: exported }, { forceFullSave: true });
    const { definition } = await service.load(BLUEPRINT_ID);

    const loadedBox = flattenOrnateExport(definition.ornateShapes).find(
      (shape) => shape.attrs?.id === "sheet-a-moved-shape-sheet-a"
    );
    expect(loadedBox?.attrs).toMatchObject({
      [ANNOTATION_BOX_ATTR]: [0.52, 0.4, 0.05, 0.02],
      [ANNOTATION_ASSET_ATTR]: { space: "sp_assets", externalId: "P-1A" },
    });
  });

  it("leave boxes saved by 1.1.0 (no record) exactly as they were: same load, never moved or re-linked", async () => {
    // A 1.1.0 blueprint: boxes without the record, one nudged and one re-linked by the user since.
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    const nudged = hydrateTestBox(ornate, sheet, { edge: "nudged" }, { legacy: true });
    nudged.setAttrs({ x: nudged.x() + 30, width: nudged.width() + 12 });
    const relinked = hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.5 }, { legacy: true });
    relinked.setAttr("coreAssetExternalId", "X-9");
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.8 }, { legacy: true });
    const savedBy110: OrnateExport = structuredClone(ornate.export());
    for (const shape of flattenOrnateExport(savedBy110)) {
      expect(shape.attrs).not.toHaveProperty(ANNOTATION_BOX_ATTR);
      expect(shape.attrs).not.toHaveProperty(ANNOTATION_ASSET_ATTR);
    }

    await reload(savedBy110);

    // Loading adds nothing to the boxes: they export exactly as 1.1.0 saved them.
    const boxesOf = (shapes: OrnateExport) =>
      flattenOrnateExport(shapes).filter((shape) => shape.attrs?.type !== "FILE_URL");
    expect(boxesOf(ornate.export())).toEqual(boxesOf(savedBy110));
    const loaded = structuredClone(ornate.export());

    // CDF moved and re-linked both annotations, removed one and added one.
    const source = createAnnotationUpdateSource(
      fakeCdfReads({
        [FILE]: [
          { edge: "nudged", x: 0.15, y: 0.12 },
          { edge: "relinked", x: 0.5, asset: "P-7" },
          { edge: "new", x: 0.3, y: 0.6 },
        ],
      })
    );
    const report = await checkBlueprintUpdates([source], {
      ornate,
      blueprint: makeBlueprintDefinition({ externalId: BLUEPRINT_ID, ornateShapes: savedBy110 }),
      signal: new AbortController().signal,
    });

    expect(report.sheets[0].groups.map((group) => [group.id, group.rows.length])).toEqual([
      ["annotations:added", 1],
      ["annotations:removed", 1],
    ]);
    // A check writes nothing to the canvas, so no record either.
    expect(ornate.export()).toEqual(loaded);
  });
});
