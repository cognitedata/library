import { createAnnotationUpdateSource } from "@/Blueprint/updates/annotation-source";
import {
  applyBlueprintUpdates,
  checkBlueprintUpdates,
  recheckBlueprintUpdates,
  updateRowEntries,
} from "@/Blueprint/updates/blueprint-updates";
import { createFileVersionSource } from "@/Blueprint/updates/file-version-source";
import { maintainSheetCopies, notifyRemovedOnce } from "@/Blueprint/updates/sheet-copy-maintenance";
import {
  addTestSheet,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "@/Blueprint/updates/test-fixtures";
import { sheetCopyView } from "@/ornate/shapes/file-url/sheet-copy-view";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

const old = "drawing_Rev2.pdf";
const next = "drawing_Rev10.pdf";
function setup() {
  const retrieve = vi.fn(
    async ([{ instanceId, externalId }]: {
      instanceId?: { externalId: string };
      externalId?: string;
    }[]) => [
      { uploaded: true, uploadedTime: 1000, name: instanceId?.externalId ?? externalId ?? "" },
    ]
  );
  const api = {
    views: { retrieve: vi.fn().mockResolvedValue({ items: [sheetCopyView] }) },
    files: { retrieve },
    instances: {
      retrieve: vi.fn().mockResolvedValue({ items: [] }),
      upsert: vi.fn(),
      list: vi.fn().mockResolvedValue({ items: [{ externalId: next }] }),
    },
  };
  const client = api as unknown as CogniteClient;
  const reads = fakeCdfReads({ [next]: [{ edge: "added" }], "other.pdf": [{ edge: "another" }] });
  const notify = vi.fn();
  const sources = [
    createFileVersionSource(client, reads.fetchAnnotations, () =>
      notifyRemovedOnce("removed-test", notify)
    ),
    createAnnotationUpdateSource(reads),
  ];
  const check = () =>
    checkBlueprintUpdates(sources, {
      ornate,
      blueprint: undefined,
      signal: new AbortController().signal,
    });
  return { api, client, reads, notify, sources, check };
}
let ornate: ReturnType<typeof createTestCanvas>;
beforeEach(() => {
  ornate = createTestCanvas("version-regression");
});
afterEach(() => {
  ornate.destroy();
  document.body.innerHTML = "";
});
it("updates the revision and its boxes together; undo and redo keep the same sheet", async () => {
  const { check, sources, reads } = setup();
  const sheet = addTestSheet(ornate, { id: "s", file: old });
  sheet.setAttrs({
    sheetSourceVersion: "old",
    sheetCopyReference: { space: "saved", externalId: "original" },
  });
  hydrateTestBox(ornate, sheet, { edge: "obsolete" });
  addTestSheet(ornate, { id: "other", file: "other.pdf" });
  ornate.history.rebase();
  const report = await check();
  expect(report.sheets[0].groups[0].label).toBe("New document version");
  expect(sheet.attrs.fileReference.externalId).toBe(old);
  // The annotation changes are listed against the new version, never against the old document.
  expect(reads.fetchAnnotations).not.toHaveBeenCalledWith(
    expect.objectContaining({ fileReference: expect.objectContaining({ externalId: old }) }),
    expect.anything()
  );
  expect(reads.fetchAnnotations).toHaveBeenCalledWith(
    expect.objectContaining({ fileReference: expect.objectContaining({ externalId: next }) }),
    expect.objectContaining({ fresh: true })
  );
  expect(report.sheets[0].groups.map((group) => group.id)).toEqual([
    "file-version:version",
    "file-version:added",
    "file-version:removed",
  ]);
  await report.sheets[0].changes[0].prepare?.();
  const result = applyBlueprintUpdates({
    ornate,
    sheets: report.sheets,
    sources,
    getBlueprint: () => undefined,
    commitBlueprint: () => {},
  });
  expect(result).toMatchObject({ recorded: true, sheetCount: 2 });
  expect(ornate.history.getState().undoLabel).toBe("Apply updates");
  expect(boxIdsOf(ornate, "s")).toEqual(["s-added-shape-s"]);
  expect(sheet.attrs.fileReference.externalId).toBe(next);
  ornate.history.undo();
  expect(boxIdsOf(ornate, "s")).toEqual(["s-obsolete-shape-s"]);
  expect(sheet.attrs.fileReference.externalId).toBe(old);
  ornate.history.redo();
  expect(sheet.attrs.fileReference.externalId).toBe(next);
  expect(boxIdsOf(ornate, "s")).toEqual(["s-added-shape-s"]);
});
it("never treats a missing original as removed annotations, and notifies once", async () => {
  const { api, check, reads, notify } = setup();
  const sheet = addTestSheet(ornate, { id: "s", file: old });
  sheet.setAttr("sheetCopyReference", { space: "saved", externalId: "original" });
  api.files.retrieve.mockRejectedValue({ status: 404 });
  for (let i = 0; i < 2; i++)
    expect((await check()).sheets[0]).toMatchObject({
      errors: ["Its document is no longer in CDF."],
      groups: [],
    });
  expect(notify).toHaveBeenCalledTimes(1);
  expect(reads.fetchAnnotations).not.toHaveBeenCalled();
});
it.each(["denied", "not uploaded"])("does not claim a %s source is removed", async (reason) => {
  const { api, check, reads, notify } = setup();
  addTestSheet(ornate, { id: "s", file: old }).setAttr("sheetCopyReference", {
    externalId: "original",
  });
  if (reason === "denied") api.files.retrieve.mockRejectedValue({ status: 403 });
  else api.files.retrieve.mockResolvedValue([{ uploaded: false, name: old, uploadedTime: 0 }]);
  expect((await check()).sheets[0].errors).toEqual([
    "Couldn't check for a new version of this document.",
  ]);
  expect(notify).not.toHaveBeenCalled();
  expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
});
it("still reports annotation updates for a sheet whose version check failed", async () => {
  const { api, check, reads } = setup();
  api.instances.list.mockRejectedValue({ status: 403 });
  reads.fileExists.mockResolvedValue(true);
  const sheet = addTestSheet(ornate, { id: "s", file: old });
  hydrateTestBox(ornate, sheet, { edge: "kept" });
  ornate.history.rebase();
  const report = await check();
  expect(report.sheets).toHaveLength(1);
  expect(report.sheets[0].errors).toEqual(["Couldn't check for a new version of this document."]);
  expect(report.sheets[0].groups.map((group) => group.id)).toEqual(["annotations:removed"]);
});
it("checks a legacy sheet without writing; a copy denial still applies from source", async () => {
  const { api, check, sources } = setup();
  const node = addTestSheet(ornate, { id: "s", file: old });
  const before = { ...node.attrs };
  ornate.history.rebase();
  const report = await check();
  expect(api.instances.upsert).not.toHaveBeenCalled();
  expect(node.attrs).toEqual(before);
  api.instances.upsert.mockRejectedValue({ status: 403 });
  await report.sheets[0].changes[0].prepare?.();
  const result = applyBlueprintUpdates({
    ornate,
    sources,
    sheets: report.sheets,
    getBlueprint: () => undefined,
    commitBlueprint: () => {},
  });
  expect(result).toMatchObject({ sheetCount: 1, failedSheetCount: 0 });
  expect(node.attrs.fileReference.externalId).toBe(next);
  expect(node.attrs.sheetCopyReference).toBeUndefined();
  expect(boxIdsOf(ornate, "s")).toEqual(["s-added-shape-s"]);
});
it("backfills on open and add but leaves a source-only sheet unchanged on copy denial", async () => {
  const { api, client } = setup();
  const sheet = addTestSheet(ornate, { id: "s", file: old });
  ornate.history.rebase();
  const stop = maintainSheetCopies(client, ornate, true, vi.fn());
  await vi.waitFor(() => expect(sheet.attrs.sheetCopyReference).toBeDefined());
  sheet.x(90);
  ornate.emitSaveEvent({ history: "Move" });
  ornate.history.undo();
  expect(sheet.attrs.sheetCopyReference).toBeDefined();
  const another = addTestSheet(ornate, { id: "added", file: old });
  await vi.waitFor(() =>
    expect(another.attrs.sheetCopyReference).toEqual(sheet.attrs.sheetCopyReference)
  );
  api.files.retrieve.mockClear().mockImplementation(async ([{ instanceId }]) => {
    if (instanceId?.externalId.startsWith("sheet-copy-")) throw { status: 403 };
    return [{ uploaded: true, uploadedTime: 1000, name: "other.pdf" }];
  });
  const denied = addTestSheet(ornate, { id: "denied", file: "other.pdf" });
  await vi.waitFor(() =>
    expect(api.files.retrieve).toHaveBeenCalledWith(
      [
        {
          instanceId: {
            space: expect.anything(),
            externalId: expect.stringMatching(/^sheet-copy-/),
          },
        },
      ],
      expect.anything()
    )
  );
  expect(denied.attrs.sheetCopyReference).toBeUndefined();
  expect(denied.attrs.fileReference.externalId).toBe("other.pdf");
  stop();
});
it("applies nothing from a declined version, and only the accepted annotation changes of an accepted one", async () => {
  const { check, sources } = setup();
  const sheet = addTestSheet(ornate, { id: "s", file: old });
  sheet.setAttrs({
    sheetSourceVersion: "old",
    sheetCopyReference: { space: "saved", externalId: "original" },
  });
  hydrateTestBox(ornate, sheet, { edge: "obsolete" });
  ornate.history.rebase();
  const report = await check();
  await report.sheets[0].changes[0].prepare?.();
  const rows = updateRowEntries(report.sheets);
  const version = rows.find((entry) => entry.row.kind === "version");
  const added = rows.find((entry) => entry.row.kind === "added");
  const removed = rows.find((entry) => entry.row.kind === "removed");
  expect(added?.row.dependsOn).toBe(version?.row.key);
  const apply = (accepted: string[]) =>
    applyBlueprintUpdates({
      ornate,
      sources,
      sheets: report.sheets,
      accepted: new Set(accepted),
      getBlueprint: () => undefined,
      commitBlueprint: () => {},
    });

  // An annotation change alone, with the version declined, changes nothing.
  expect(apply([added?.id ?? ""])).toMatchObject({ recorded: false, sheetCount: 0 });
  expect(sheet.attrs.fileReference.externalId).toBe(old);

  // The version with one of its two annotation changes.
  const result = apply([version?.id ?? "", added?.id ?? ""]);
  expect(result).toMatchObject({ recorded: true, sheetCount: 1 });
  expect(sheet.attrs.fileReference.externalId).toBe(next);
  expect(boxIdsOf(ornate, "s")).toEqual(["s-added-shape-s", "s-obsolete-shape-s"]);
  expect(removed).toBeDefined();
  ornate.history.undo();
  expect(sheet.attrs.fileReference.externalId).toBe(old);
});
it("offers the new document for the sheet's After view and finds the version again after undo", async () => {
  const { check, sources } = setup();
  const sheet = addTestSheet(ornate, { id: "s", file: old });
  sheet.setAttrs({
    sheetSourceVersion: "old",
    sheetCopyReference: { space: "saved", externalId: "original" },
  });
  ornate.history.rebase();
  const report = await check();
  expect(report.sheets[0].changes[0].afterDocument).toMatchObject({
    fileReference: { externalId: next },
  });
  await report.sheets[0].changes[0].prepare?.();
  applyBlueprintUpdates({
    ornate,
    sources,
    sheets: report.sheets,
    getBlueprint: () => undefined,
    commitBlueprint: () => {},
  });
  // Applied: the sheet shows the new version, so the local look-again finds no version change.
  const applied = recheckBlueprintUpdates(sources, {
    ornate,
    blueprint: undefined,
    previous: report,
  });
  expect(updateRowEntries(applied.sheets).some((entry) => entry.row.kind === "version")).toBe(
    false
  );
  ornate.history.undo();
  const undone = recheckBlueprintUpdates(sources, {
    ornate,
    blueprint: undefined,
    previous: applied,
  });
  expect(updateRowEntries(undone.sheets).map((entry) => entry.row.kind)).toContain("version");
});
