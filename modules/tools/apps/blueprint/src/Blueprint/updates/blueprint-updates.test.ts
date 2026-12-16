import type { BlueprintDefinition } from "@/Blueprint/typings";
import { diagramAnnotationBoundsOnSheet } from "@/Blueprint/utils/annotation-canvas";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { buildSnapshot } from "@/ornate/history/snapshot-diff";
import { LOCKED_REASON } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes/rect/rect";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ANNOTATION_BOX_ATTR } from "./annotation-record";
import { createAnnotationUpdateSource } from "./annotation-source";
import {
  PREVIEW_FAILED_MESSAGE,
  SHEET_CHECK_FAILED_MESSAGE,
  acceptedChanges,
  appliableSheets,
  applyBlueprintUpdates,
  checkBlueprintUpdates,
  recheckBlueprintUpdates,
  updateRowEntries,
  updateRowId,
  withFollowingRows,
} from "./blueprint-updates";
import {
  type TestAnnotation,
  addTestSheet,
  annotationFor,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "./test-fixtures";
import type { BlueprintUpdateSource, SheetUpdateReport } from "./types";

const FILE_A = "068-195-0406_Rev5.pdf";
const FILE_B = "068-195-0407_Rev2.pdf";

/** The canvas as canvas history sees it (runtime-only attrs left out). */
const mainSnapshot = (ornate: CogniteOrnate) =>
  buildSnapshot({ main: ornate.exportByLayer().main ?? [] });

describe("blueprint updates", () => {
  let ornate: CogniteOrnate;
  let blueprint: BlueprintDefinition;

  const commitBlueprint = (update: (current: BlueprintDefinition) => BlueprintDefinition) => {
    blueprint = update(blueprint);
  };

  beforeEach(() => {
    ornate = createTestCanvas("blueprint-updates-host");
    blueprint = makeBlueprintDefinition({
      externalId: "bp-1",
      ruleGroups: [
        makeRuleGroup({ id: "g-all" }),
        makeRuleGroup({ id: "g-p1", tags: ["P-1"] }),
        makeRuleGroup({ id: "g-p1a", tags: ["P-1A"] }),
      ],
      shapeRuleGroups: {},
    });
    // Like BlueprintPage: undo/redo carry the rule groups of the shapes they add or remove.
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => blueprint.shapeRuleGroups,
        updateShapeRuleGroups: (updater) => {
          blueprint = { ...blueprint, shapeRuleGroups: updater(blueprint.shapeRuleGroups) };
        },
      })
    );
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const sourceFor = (annotationsByFile: Record<string, TestAnnotation[]>) =>
    createAnnotationUpdateSource(fakeCdfReads(annotationsByFile));

  const check = (sources: BlueprintUpdateSource[], sheetId?: string) =>
    checkBlueprintUpdates(sources, {
      ornate,
      blueprint,
      scope: sheetId ? { sheetId } : {},
      signal: new AbortController().signal,
    });

  const apply = (
    sheets: Parameters<typeof applyBlueprintUpdates>[0]["sheets"],
    source: BlueprintUpdateSource,
    accepted?: ReadonlySet<string>
  ) =>
    applyBlueprintUpdates({
      ornate,
      sheets,
      accepted,
      sources: [source],
      getBlueprint: () => blueprint,
      commitBlueprint,
    });

  describe("checkBlueprintUpdates", () => {
    it("lists the sheets with changes or errors in canvas order and counts every sheet checked", async () => {
      const a = addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      addTestSheet(ornate, { id: "sheet-b", file: FILE_B, x: 1200 });
      addTestSheet(ornate, { id: "sheet-c", file: "broken.pdf", x: 2400, loaded: false });
      hydrateTestBox(ornate, a, { edge: "a1" });
      const source = sourceFor({ [FILE_A]: [{ edge: "a1" }], [FILE_B]: [{ edge: "b1" }] });

      const report = await check([source]);

      expect(report.checkedSheetCount).toBe(3);
      expect(report.sheets.map((sheet) => [sheet.id, sheet.label])).toEqual([
        ["sheet-b", FILE_B],
        ["sheet-c", "broken.pdf"],
      ]);
      expect(report.sheets[0].groups.map((group) => group.id)).toEqual(["annotations:added"]);
      expect(report.sheets[1]).toMatchObject({
        groups: [],
        errors: ["Its document couldn't be opened."],
      });
      expect(appliableSheets(report.sheets).map((sheet) => sheet.id)).toEqual(["sheet-b"]);
    });

    it("checks only the sheet in scope", async () => {
      addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      addTestSheet(ornate, { id: "sheet-b", file: FILE_B, x: 1200 });
      const reads = fakeCdfReads({ [FILE_A]: [{ edge: "a1" }], [FILE_B]: [{ edge: "b1" }] });

      const report = await check([createAnnotationUpdateSource(reads)], "sheet-b");

      expect(report.checkedSheetCount).toBe(1);
      expect(report.sheets.map((sheet) => sheet.id)).toEqual(["sheet-b"]);
      expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    });

    it("explains, per sheet, that a failing source couldn't check it", async () => {
      addTestSheet(ornate, { id: "sheet-a" });
      const failing: BlueprintUpdateSource = {
        id: "versions",
        historyLabel: "Update sheets",
        detect: vi.fn().mockRejectedValue(new Error("boom")),
      };

      const report = await check([failing]);

      expect(report.sheets).toEqual([
        expect.objectContaining({ id: "sheet-a", errors: [SHEET_CHECK_FAILED_MESSAGE] }),
      ]);
    });

    it("lists a locked sheet's changes but blocks them, with the reason", async () => {
      addTestSheet(ornate, { id: "sheet-a", locked: true });

      const report = await check([sourceFor({ [FILE_A]: [{ edge: "a1" }] })]);

      expect(report.sheets[0]).toMatchObject({ id: "sheet-a", blockedReason: LOCKED_REASON });
      expect(appliableSheets(report.sheets)).toEqual([]);
      const rows = updateRowEntries(report.sheets);
      expect(rows.length).toBeGreaterThan(0);
      expect(rows.every((entry) => entry.row.blocked === LOCKED_REASON)).toBe(true);
      expect(acceptedChanges(report.sheets)).toEqual([]);
    });

    it("lists a new document version's changes with geometry, ready for the Updates tab", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE_A, x: 100, y: 50 });
      const gone = hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.3 });
      const relinked = hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.5, asset: "P-1" });
      const moved = hydrateTestBox(ornate, sheet, { edge: "moved", x: 0.7 });
      ornate.history.rebase();
      const rect = (node: typeof gone) => {
        const { x, y, width, height } = node.getClientRect({ relativeTo: ornate.layers.main });
        return { x, y, width, height };
      };
      const goneRect = rect(gone);
      const relinkedRect = rect(relinked);
      const movedRect = rect(moved);

      const report = await check([
        sourceFor({
          [FILE_A]: [
            { edge: "relinked", x: 0.5, asset: "P-1A", text: "Pump 1A" },
            { edge: "moved", x: 0.75, y: 0.3 },
            { edge: "new", x: 0.2, y: 0.6 },
          ],
        }),
      ]);

      const rows = Object.fromEntries(
        updateRowEntries(report.sheets).map(({ row }) => [row.kind, row])
      );
      expect(rows.removed.before).toEqual(goneRect);
      expect(rows.assetChanged).toMatchObject({
        before: relinkedRect,
        tagChange: { from: "Name of P-1", to: "Pump 1A" },
      });
      expect(rows.moved.before).toEqual(movedRect);
      expect(rows.added.after).toEqual(
        diagramAnnotationBoundsOnSheet(
          sheet,
          annotationFor("sheet-a", { edge: "new", x: 0.2, y: 0.6 }),
          ornate.layers.main
        )
      );
      expect(rows.moved.after).toEqual(
        diagramAnnotationBoundsOnSheet(
          sheet,
          annotationFor("sheet-a", { edge: "moved", x: 0.75, y: 0.3 }),
          ornate.layers.main
        )
      );
      expect(rows.added.before).toBeUndefined();
    });

    it("records a change that can't be previewed as a sheet error and keeps its version row", async () => {
      addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      const versionOnly: BlueprintUpdateSource = {
        id: "versions",
        historyLabel: "Update sheets",
        detect: async () => ({
          changes: [
            {
              sourceId: "versions",
              sheetId: "sheet-a",
              groups: [
                {
                  id: "version",
                  label: "New document version",
                  rows: [{ key: "v2", title: "v2", kind: "version" }],
                },
              ],
              preview: async () => {
                throw new Error("read failed");
              },
              apply: () => ({ touchedKeys: [], removedKeys: [], linkChanges: [] }),
            },
          ],
          errors: [],
        }),
      };

      const report = await check([versionOnly]);

      expect(report.sheets[0].errors).toEqual([PREVIEW_FAILED_MESSAGE]);
      expect(report.sheets[0].groups[0].rows[0].key).toBe("v2");
    });

    it("asks no further source once cancelled", async () => {
      addTestSheet(ornate, { id: "sheet-a" });
      const controller = new AbortController();
      const second = { id: "second", historyLabel: "x", detect: vi.fn() };
      const first: BlueprintUpdateSource = {
        id: "first",
        historyLabel: "x",
        detect: async () => {
          controller.abort();
          return { changes: [], errors: [] };
        },
      };

      await checkBlueprintUpdates([first, second], {
        ornate,
        blueprint,
        signal: controller.signal,
      });

      expect(second.detect).not.toHaveBeenCalled();
    });
  });

  describe("update rows", () => {
    const row = (key: string, extra: Record<string, unknown> = {}) => ({
      key,
      title: key,
      kind: "added" as const,
      ...extra,
    });
    const change = (
      sheetId: string,
      rows: ReturnType<typeof row>[],
      sourceId = "annotations"
    ): SheetUpdateReport["changes"][number] => ({
      sourceId,
      sheetId,
      groups: [{ id: "added", label: "Added", rows }],
      apply: vi.fn(() => ({ touchedKeys: [], removedKeys: [], linkChanges: [] })),
    });
    const sheet = (id: string, rows: ReturnType<typeof row>[], extra: object = {}) => {
      const changes = [change(id, rows)];
      return {
        id,
        label: id,
        errors: [],
        changes,
        groups: [
          {
            id: "annotations:added",
            label: "Added",
            rows,
          },
        ],
        ...extra,
      } satisfies SheetUpdateReport;
    };

    it("names a change by its sheet, group and key, the same for the same change", () => {
      const sheets = [sheet("a", [row("e1"), row("e2")]), sheet("b", [row("e3")])];
      expect(updateRowEntries(sheets).map((entry) => entry.id)).toEqual([
        updateRowId("a", "annotations:added", "e1"),
        updateRowId("a", "annotations:added", "e2"),
        updateRowId("b", "annotations:added", "e3"),
      ]);
      expect(updateRowId("a", "annotations:added", "e1")).toBe("a|annotations:added|e1");
    });

    it("hands each change only the keys of the rows accepted, and leaves out the rest", () => {
      const sheets = [sheet("a", [row("e1"), row("e2")]), sheet("b", [row("e3")])];

      const accepted = acceptedChanges(
        sheets,
        new Set([updateRowId("a", "annotations:added", "e2")])
      );

      expect(accepted.map(({ sheetId, keys }) => [sheetId, [...keys]])).toEqual([["a", ["e2"]]]);
      expect(acceptedChanges(sheets).map(({ keys }) => [...keys])).toEqual([["e1", "e2"], ["e3"]]);
    });

    it("never accepts blocked rows or the rows of a blocked sheet", () => {
      const sheets = [
        sheet("a", [row("e1"), row("e2", { blocked: LOCKED_REASON })]),
        sheet("b", [row("e3")], { blockedReason: LOCKED_REASON }),
      ];

      expect(acceptedChanges(sheets).map(({ sheetId, keys }) => [sheetId, [...keys]])).toEqual([
        ["a", ["e1"]],
      ]);
    });

    it("takes the changes that follow a new version along with it", () => {
      const versionRow = row("v2", { kind: "version" });
      const follower = row("e1", { dependsOn: "v2" });
      const lead = sheet("a", [versionRow, follower]);
      const other = sheet("b", [row("e1", { dependsOn: "v2" })]);

      const ids = withFollowingRows([lead, other], [updateRowId("a", "annotations:added", "v2")]);

      expect([...ids].sort()).toEqual([
        updateRowId("a", "annotations:added", "e1"),
        updateRowId("a", "annotations:added", "v2"),
      ]);
    });
  });

  describe("recheckBlueprintUpdates", () => {
    it("finds the changes again from what the check read, without asking CDF", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      hydrateTestBox(ornate, sheet, { edge: "kept" });
      const reads = fakeCdfReads({ [FILE_A]: [{ edge: "kept" }, { edge: "new", x: 0.6 }] });
      const source = createAnnotationUpdateSource(reads);
      const previous = await check([source]);
      expect(updateRowEntries(previous.sheets)).toHaveLength(1);
      expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);

      // The user deleted the kept box: it is "added" again from CDF's point of view.
      ornate.stage.findOne("#sheet-a-kept-shape-sheet-a")?.destroy();
      const next = recheckBlueprintUpdates([source], { ornate, blueprint, previous });

      expect(updateRowEntries(next.sheets).map((entry) => entry.row.key)).toEqual([
        expect.stringContaining("kept"),
        expect.stringContaining("new"),
      ]);
      expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    });

    it("drops a change once the canvas matches CDF and keeps the sheets it couldn't check", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      hydrateTestBox(ornate, sheet, { edge: "kept" });
      addTestSheet(ornate, { id: "sheet-b", file: "broken.pdf", x: 1200, loaded: false });
      const source = sourceFor({ [FILE_A]: [{ edge: "kept" }, { edge: "new", x: 0.6 }] });
      const previous = await check([source]);
      apply(previous.sheets, source);

      const next = recheckBlueprintUpdates([source], { ornate, blueprint, previous });

      expect(next.sheets.map((entry) => [entry.id, entry.groups.length])).toEqual([["sheet-b", 0]]);
      expect(next.sheets[0].errors).toEqual(["Its document couldn't be opened."]);
    });

    it("blocks the changes of a sheet locked since the check, and forgets sheets that are gone", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      addTestSheet(ornate, { id: "sheet-b", file: FILE_B, x: 1200 }).setAttr("locked", false);
      const source = sourceFor({ [FILE_A]: [{ edge: "a1" }], [FILE_B]: [{ edge: "b1" }] });
      const previous = await check([source]);
      sheet.setAttr("locked", true);
      ornate.stage.findOne("#sheet-b")?.destroy();

      const next = recheckBlueprintUpdates([source], { ornate, blueprint, previous });

      expect(next.sheets.map((entry) => entry.id)).toEqual(["sheet-a"]);
      expect(next.sheets[0].blockedReason).toBe(LOCKED_REASON);
    });

    it("keeps the last changes of a source that can't look again", async () => {
      addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      const sticky: BlueprintUpdateSource = {
        id: "sticky",
        historyLabel: "x",
        detect: async () => ({
          changes: [
            {
              sourceId: "sticky",
              sheetId: "sheet-a",
              groups: [{ id: "g", label: "G", rows: [{ key: "k", title: "K", kind: "added" }] }],
              apply: () => ({ touchedKeys: [], removedKeys: [], linkChanges: [] }),
            },
          ],
          errors: [],
        }),
      };
      const previous = await check([sticky]);

      const next = recheckBlueprintUpdates([sticky], { ornate, blueprint, previous });

      expect(updateRowEntries(next.sheets).map((entry) => entry.row.key)).toEqual(["k"]);
    });
  });

  describe("applyBlueprintUpdates", () => {
    /** Sheet A: a kept box, a box CDF removed (with the user's shapes around it) and a moved box. Sheet B: one new annotation. */
    const setUpCanvas = () => {
      const a = addTestSheet(ornate, { id: "sheet-a", file: FILE_A, x: 100, y: 50, scale: 0.8 });
      const b = addTestSheet(ornate, { id: "sheet-b", file: FILE_B, x: 1200 });
      hydrateTestBox(ornate, a, { edge: "kept" });
      const gone = hydrateTestBox(ornate, a, { edge: "gone", x: 0.3, asset: "P-9" });
      hydrateTestBox(ornate, a, { edge: "moved", x: 0.5 });
      hydrateTestBox(ornate, b, { edge: "b-kept" });
      ornate.addShape([
        new Rect({
          id: "user-drawing",
          name: "drawing",
          userGenerated: true,
          parentFileId: "sheet-a",
          coreAssetExternalId: "P-9",
          x: 300,
          y: 300,
          width: 20,
          height: 20,
        }),
        new Rect({
          id: "ts-chip",
          name: "drawing",
          parentAssetShapeId: gone.id(),
          coreTimeseriesExternalId: "ts-1",
          x: 320,
          y: 300,
          width: 20,
          height: 10,
        }),
      ]);
      blueprint = {
        ...blueprint,
        shapeRuleGroups: {
          "sheet-a-kept-shape-sheet-a": ["g-all"],
          [gone.id()]: ["g-all"],
          "user-drawing": ["g-all"],
        },
      };
      ornate.history.rebase();
      return sourceFor({
        [FILE_A]: [{ edge: "kept" }, { edge: "moved", x: 0.6, y: 0.2 }],
        [FILE_B]: [{ edge: "b-kept" }, { edge: "b-new", x: 0.4, asset: "P-1A" }],
      });
    };

    it("applies every change as one 'Update annotations' undo step that undo and redo restore exactly", async () => {
      const source = setUpCanvas();
      const report = await check([source]);
      const before = mainSnapshot(ornate);
      const groupsBefore = structuredClone(blueprint.shapeRuleGroups);
      const onUserEdit = vi.fn();
      ornate.history.setUserEditListener(onUserEdit);

      const result = apply(report.sheets, source);

      expect(result).toMatchObject({ recorded: true, sheetCount: 2, failedSheetCount: 0 });
      expect(ornate.history.getState()).toMatchObject({
        undoDepth: 1,
        undoLabel: HISTORY_LABELS.updateAnnotations,
      });
      // Recorded steps are what "Last edited" counts as the user's edits.
      expect(onUserEdit).toHaveBeenCalledTimes(1);
      expect(boxIdsOf(ornate, "sheet-a")).toEqual([
        "sheet-a-kept-shape-sheet-a",
        "sheet-a-moved-shape-sheet-a",
        "user-drawing",
      ]);
      expect(boxIdsOf(ornate, "sheet-b")).toEqual([
        "sheet-b-b-kept-shape-sheet-b",
        "sheet-b-b-new-shape-sheet-b",
      ]);
      const after = mainSnapshot(ornate);
      const groupsAfter = structuredClone(blueprint.shapeRuleGroups);
      expect(groupsAfter).toEqual({
        "sheet-a-kept-shape-sheet-a": ["g-all"],
        "user-drawing": ["g-all"],
        "sheet-b-b-new-shape-sheet-b": ["g-all", "g-p1a"],
      });

      for (let round = 0; round < 2; round++) {
        ornate.history.undo();
        expect(mainSnapshot(ornate)).toEqual(before);
        expect(blueprint.shapeRuleGroups).toEqual(groupsBefore);

        ornate.history.redo();
        expect(mainSnapshot(ornate)).toEqual(after);
        expect(blueprint.shapeRuleGroups).toEqual(groupsAfter);
      }
    });

    it("removes boxes CDF no longer has without tombstones and keeps the user's own shapes", async () => {
      const source = setUpCanvas();
      const report = await check([source]);

      const result = apply(report.sheets, source);

      expect(result.removedKeys).toEqual(["sheet-a-gone-shape-sheet-a"]);
      expect(ornate.stage.findOne("#user-drawing")).toBeDefined();
      expect(ornate.stage.findOne("#ts-chip")).toBeDefined();
      expect(
        ornate.stage.findOne("#sheet-a")?.getAttr("suppressedDiagramAnnotationIds")
      ).toBeUndefined();
    });

    it("moves a box to where CDF has it now", async () => {
      const source = setUpCanvas();
      const report = await check([source]);
      apply(report.sheets, source);

      const recheck = await check([source]);

      expect(recheck.sheets).toEqual([]);
    });

    it("applies only the accepted rows, as one undo step, and leaves the others listed", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE_A });
      hydrateTestBox(ornate, sheet, { edge: "gone" });
      ornate.history.rebase();
      const source = sourceFor({
        [FILE_A]: [
          { edge: "n1", x: 0.2 },
          { edge: "n2", x: 0.6 },
        ],
      });
      const report = await check([source]);
      const added = updateRowEntries(report.sheets).filter((entry) => entry.row.kind === "added");
      expect(added).toHaveLength(2);

      const result = apply(report.sheets, source, new Set([added[0].id]));

      expect(result).toMatchObject({ recorded: true, sheetCount: 1 });
      expect(ornate.history.getState().undoDepth).toBe(1);
      expect(boxIdsOf(ornate, "sheet-a")).toEqual([
        "sheet-a-gone-shape-sheet-a",
        "sheet-a-n1-shape-sheet-a",
      ]);
      const next = recheckBlueprintUpdates([source], { ornate, blueprint, previous: report });
      expect(
        updateRowEntries(next.sheets)
          .map((entry) => entry.row.kind)
          .sort()
      ).toEqual(["added", "removed"]);
    });

    it("places a box CDF moved at the new bbox and records it, even after the user nudged it", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a", x: 100, y: 50, scale: 0.8 });
      const box = hydrateTestBox(ornate, sheet, { edge: "e1", x: 0.5, y: 0.2 });
      box.x(box.x() + 25);
      ornate.emitSaveEvent({ history: HISTORY_LABELS.move });
      const nudged = { x: box.x(), y: box.y() };
      const source = sourceFor({ [FILE_A]: [{ edge: "e1", x: 0.6, y: 0.25 }] });

      apply((await check([source])).sheets, source);

      const expected = diagramAnnotationBoundsOnSheet(
        sheet,
        annotationFor("sheet-a", { edge: "e1", x: 0.6, y: 0.25 }),
        ornate.layers.main
      );
      expect({ x: box.x(), y: box.y(), width: box.width(), height: box.height() }).toEqual(
        expected
      );
      expect(box.getAttr(ANNOTATION_BOX_ATTR)).toEqual([0.6, 0.25, 0.05, 0.02]);

      ornate.history.undo();
      expect({ x: box.x(), y: box.y() }).toEqual(nudged);
      expect(box.getAttr(ANNOTATION_BOX_ATTR)).toEqual([0.5, 0.2, 0.05, 0.02]);
      ornate.history.redo();
      expect(ornate.stage.findOne(`#${box.id()}`)?.getAttr(ANNOTATION_BOX_ATTR)).toEqual([
        0.6, 0.25, 0.05, 0.02,
      ]);
    });

    it("leaves a box the user nudged alone when only other changes on its sheet are applied", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const box = hydrateTestBox(ornate, sheet, { edge: "kept" });
      box.setAttrs({ x: box.x() + 40, width: box.width() * 2 });
      ornate.history.rebase();
      const adjusted = { x: box.x(), width: box.width() };
      const source = sourceFor({ [FILE_A]: [{ edge: "kept" }, { edge: "new", x: 0.6 }] });

      const result = apply((await check([source])).sheets, source);

      expect(result.sheetCount).toBe(1);
      expect({ x: box.x(), width: box.width() }).toEqual(adjusted);
    });

    it("re-links a box whose asset changed and swaps its asset-tagged rule groups", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const box = hydrateTestBox(ornate, sheet, { edge: "e1", asset: "P-1" });
      blueprint = { ...blueprint, shapeRuleGroups: { [box.id()]: ["g-all", "g-p1"] } };
      ornate.history.rebase();
      const source = sourceFor({ [FILE_A]: [{ edge: "e1", asset: "P-1A", text: "Pump 1A" }] });
      const report = await check([source]);

      const result = apply(report.sheets, source);

      expect(box.getAttrs()).toMatchObject({
        coreAssetExternalId: "P-1A",
        coreAssetName: "Pump 1A",
      });
      expect(blueprint.shapeRuleGroups?.[box.id()]).toEqual(["g-all", "g-p1a"]);
      expect(result.linkChanges).toEqual([
        { shapeKey: box.id(), linkAttr: "coreAssetExternalId", before: "P-1", after: "P-1A" },
      ]);
      expect(result.touchedKeys).toEqual([box.id()]);
    });

    it("skips what the canvas no longer needs: removed boxes, hidden annotations and locked sheets", async () => {
      const source = setUpCanvas();
      const report = await check([source]);
      // Since the check, the user deleted the gone box, hid the new annotation and locked sheet A.
      ornate.stage.findOne("#sheet-a-gone-shape-sheet-a")?.destroy();
      ornate.stage.findOne("#sheet-b")?.setAttr("suppressedDiagramAnnotationIds", ["b-new"]);
      ornate.stage.findOne("#sheet-a")?.setAttr("locked", true);
      ornate.history.rebase();

      const result = apply(report.sheets, source);

      expect(result).toMatchObject({ recorded: false, sheetCount: 0, failedSheetCount: 0 });
      expect(ornate.history.getState().undoDepth).toBe(0);
      expect(boxIdsOf(ornate, "sheet-b")).toEqual(["sheet-b-b-kept-shape-sheet-b"]);
    });

    it("keeps applying the other sheets when one sheet fails", async () => {
      const source = setUpCanvas();
      const report = await check([source]);
      const [first, ...rest] = report.sheets;
      const failing = {
        ...first,
        changes: first.changes.map((change) => ({
          ...change,
          apply: () => {
            throw new Error("boom");
          },
        })),
      };

      const result = apply([failing, ...rest], source);

      expect(result).toMatchObject({ recorded: true, sheetCount: 1, failedSheetCount: 1 });
      expect(boxIdsOf(ornate, "sheet-b")).toContain("sheet-b-b-new-shape-sheet-b");
    });

    it("changes nothing on a view-only canvas", async () => {
      const source = setUpCanvas();
      const report = await check([source]);
      const before = mainSnapshot(ornate);
      ornate.setReadOnly(true);

      expect(apply(report.sheets, source)).toMatchObject({ recorded: false, sheetCount: 0 });
      expect(mainSnapshot(ornate)).toEqual(before);
    });
  });

  describe("locked boxes", () => {
    const setUpLocked = () => {
      const sheet = addTestSheet(ornate, { id: "s", file: FILE_A });
      const gone = hydrateTestBox(ornate, sheet, { edge: "gone" });
      const moved = hydrateTestBox(ornate, sheet, { edge: "moved", x: 0.5 });
      const relinked = hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.7, asset: "P-1" });
      const freeGone = hydrateTestBox(ornate, sheet, { edge: "free-gone", x: 0.3 });
      const freeMoved = hydrateTestBox(ornate, sheet, { edge: "free-moved", x: 0.4 });
      ornate.history.rebase();
      const source = sourceFor({
        [FILE_A]: [
          { edge: "moved", x: 0.6, y: 0.3 },
          { edge: "relinked", x: 0.7, asset: "P-2" },
          { edge: "free-moved", x: 0.45, y: 0.3 },
        ],
      });
      return { sheet, gone, moved, relinked, freeGone, freeMoved, source };
    };

    it("leaves locked boxes alone while updating the unlocked ones, and lists them blocked", async () => {
      const { gone, moved, relinked, freeGone, freeMoved, source } = setUpLocked();
      for (const box of [gone, moved, relinked]) box.setAttr("locked", true);
      const movedX = moved.x();

      const report = await check([source]);

      // Locked boxes' changes are listed but blocked; the unlocked ones can be accepted.
      expect(report.sheets[0].blockedReason).toBeUndefined();
      const blocked = updateRowEntries(report.sheets)
        .filter((entry) => entry.row.blocked)
        .map((entry) => entry.row.blocked);
      expect(blocked).toEqual([LOCKED_REASON, LOCKED_REASON, LOCKED_REASON]);
      const result = apply(report.sheets, source);

      expect(result.removedKeys).toEqual(["s-free-gone-shape-s"]);
      expect(ornate.stage.findOne("#s-gone-shape-s")).toBeDefined();
      expect(ornate.stage.findOne("#s-free-gone-shape-s")).toBeUndefined();
      expect(freeGone.getStage()).toBeNull();
      expect(moved.x()).toBe(movedX);
      expect(freeMoved.x()).not.toBe(0);
      expect(relinked.attrs.coreAssetExternalId).toBe("P-1");

      ornate.history.undo();
      expect(ornate.stage.findOne("#s-free-gone-shape-s")).toBeDefined();
      expect(moved.x()).toBe(movedX);
    });

    it("skips boxes locked after the check and reports how many", async () => {
      const { gone, moved, source } = setUpLocked();
      const report = await check([source]);
      expect(updateRowEntries(report.sheets).some((entry) => entry.row.blocked)).toBe(false);
      gone.setAttr("locked", true);
      moved.setAttr("locked", true);

      const result = apply(report.sheets, source);

      expect(result.skippedLockedBoxes).toBe(2);
      expect(ornate.stage.findOne("#s-gone-shape-s")).toBeDefined();
    });

    it("keeps a locked sheet's changes in the report, blocked as a whole", async () => {
      const { sheet, source } = setUpLocked();
      sheet.setAttr("locked", true);

      const report = await check([source]);

      expect(report.sheets[0].blockedReason).toBe(LOCKED_REASON);
      expect(report.sheets[0].notes).toBeUndefined();
      expect(report.sheets[0].groups.length).toBeGreaterThan(0);
    });
  });

  describe("sheet changed after the check", () => {
    it("skips the sheet and says why when its document changed", async () => {
      const sheet = addTestSheet(ornate, { id: "s", file: FILE_A });
      hydrateTestBox(ornate, sheet, { edge: "old" });
      ornate.history.rebase();
      const source = sourceFor({ [FILE_A]: [{ edge: "new" }] });
      const report = await check([source]);
      sheet.setAttr("fileReference", { space: "sp", externalId: FILE_B });

      const result = apply(report.sheets, source);

      expect(result).toMatchObject({ sheetCount: 0, skippedSheetCount: 1 });
      expect(boxIdsOf(ornate, "s")).toEqual(["s-old-shape-s"]);
    });

    it("skips the sheet when its pinned version or page changed, or it left the blueprint", async () => {
      for (const change of [
        (node: ReturnType<typeof addTestSheet>) => node.setAttr("sheetSourceVersion", "v2"),
        (node: ReturnType<typeof addTestSheet>) => node.setAttr("pageNumber", 2),
        (node: ReturnType<typeof addTestSheet>) => node.remove(),
      ]) {
        const sheet = addTestSheet(ornate, { id: "s", file: FILE_A });
        const source = sourceFor({ [FILE_A]: [{ edge: "new" }] });
        const report = await check([source]);
        change(sheet);

        expect(apply(report.sheets, source)).toMatchObject({ sheetCount: 0, skippedSheetCount: 1 });
        sheet.destroy();
      }
    });

    it("applies as before when the sheet is unchanged", async () => {
      addTestSheet(ornate, { id: "s", file: FILE_A });
      const source = sourceFor({ [FILE_A]: [{ edge: "new" }] });
      const report = await check([source]);

      expect(apply(report.sheets, source)).toMatchObject({ sheetCount: 1, skippedSheetCount: 0 });
    });
  });
});
