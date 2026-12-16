import type { CogniteOrnate } from "@/ornate/ornate";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  SHEET_CHECK_MESSAGES,
  cdfFileExists,
  createAnnotationUpdateSource,
  describeAnnotationReadError,
} from "./annotation-source";
import { listBlueprintSheets } from "./sheets";
import { addTestSheet, createTestCanvas, fakeCdfReads, hydrateTestBox } from "./test-fixtures";
import type { SourceCheckResult } from "./types";

const FILE = "068-195-0406_Rev5.pdf";

describe("annotation update source", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("annotation-source-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const detect = (
    reads: ReturnType<typeof fakeCdfReads>,
    signal = new AbortController().signal
  ): Promise<SourceCheckResult> =>
    createAnnotationUpdateSource(reads).detect({
      ornate,
      blueprint: undefined,
      sheets: listBlueprintSheets(ornate),
      signal,
    });

  const changedSheets = (result: SourceCheckResult) => result.changes.map((c) => c.sheetId);
  const errorsBySheet = (result: SourceCheckResult) =>
    Object.fromEntries(result.errors.map((e) => [e.sheetId, e.message]));

  it("reads each file once, fresh and cancellable, for all the pages that show it", async () => {
    const page1 = addTestSheet(ornate, { id: "page-1", split: true, pageNumber: 1 });
    addTestSheet(ornate, { id: "page-2", split: true, pageNumber: 2, x: 1200 });
    hydrateTestBox(ornate, page1, { edge: "kept" });
    const reads = fakeCdfReads({
      [FILE]: [{ edge: "kept" }, { edge: "new-on-2", page: 2 }],
    });
    const controller = new AbortController();

    const result = await detect(reads, controller.signal);

    expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    expect(reads.fetchAnnotations).toHaveBeenCalledWith(
      expect.objectContaining({
        id: "page-1",
        fileReference: expect.objectContaining({ externalId: FILE }),
      }),
      { fresh: true, signal: controller.signal }
    );
    expect(changedSheets(result)).toEqual(["page-2"]);
    expect(result.changes[0].groups.map((g) => [g.id, g.rows.map((r) => r.key)])).toEqual([
      ["added", ["new-on-2:asset-new-on-2"]],
    ]);
    expect(result.errors).toEqual([]);
  });

  it("skips sheets it can't read and says why", async () => {
    addTestSheet(ornate, { id: "no-file", fileReference: false });
    addTestSheet(ornate, { id: "unreadable", loaded: false, file: "broken.pdf" });
    const reads = fakeCdfReads({});

    const result = await detect(reads);

    expect(errorsBySheet(result)).toEqual({
      "no-file": SHEET_CHECK_MESSAGES.noFile,
      unreadable: SHEET_CHECK_MESSAGES.unreadable,
    });
    expect(reads.fetchAnnotations).not.toHaveBeenCalled();
  });

  it("does not read an empty answer for a deleted file as 'every box was removed'", async () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: "deleted.pdf" });
    hydrateTestBox(ornate, sheet, { edge: "e1" });
    const reads = fakeCdfReads({ "deleted.pdf": [] }, []);

    const result = await detect(reads);

    expect(reads.fileExists).toHaveBeenCalledWith(
      expect.objectContaining({ externalId: "deleted.pdf" })
    );
    expect(result.changes).toEqual([]);
    expect(errorsBySheet(result)).toEqual({ "sheet-a": SHEET_CHECK_MESSAGES.missing });
  });

  it("removes every box when the file is still there but has no annotations left", async () => {
    const sheet = addTestSheet(ornate, { id: "sheet-a" });
    hydrateTestBox(ornate, sheet, { edge: "e1" });
    const reads = fakeCdfReads({ [FILE]: [] });

    const result = await detect(reads);

    expect(reads.fileExists).toHaveBeenCalledTimes(1);
    expect(result.changes[0].groups.map((g) => g.id)).toEqual(["removed"]);
  });

  it("only asks whether the file exists when CDF has nothing for a sheet that has boxes", async () => {
    addTestSheet(ornate, { id: "sheet-a" });
    const reads = fakeCdfReads({ [FILE]: [] });

    await detect(reads);

    expect(reads.fileExists).not.toHaveBeenCalled();
  });

  it("explains read failures in plain language, per sheet of that file", async () => {
    addTestSheet(ornate, { id: "denied", file: "denied.pdf" });
    addTestSheet(ornate, { id: "flaky", file: "flaky.pdf", x: 1200 });
    const reads = fakeCdfReads({});
    reads.fetchAnnotations.mockImplementation(async (config) => {
      if (config.fileReference?.externalId === "denied.pdf") {
        throw Object.assign(new Error("Forbidden"), { status: 403 });
      }
      throw new Error("Network error");
    });

    const result = await detect(reads);

    expect(errorsBySheet(result)).toEqual({
      denied: SHEET_CHECK_MESSAGES.noAccess,
      flaky: SHEET_CHECK_MESSAGES.failed,
    });
  });

  it("stops reading files once cancelled", async () => {
    addTestSheet(ornate, { id: "sheet-a", file: "a.pdf" });
    addTestSheet(ornate, { id: "sheet-b", file: "b.pdf", x: 1200 });
    const controller = new AbortController();
    const reads = fakeCdfReads({ "a.pdf": [{ edge: "new" }], "b.pdf": [{ edge: "new" }] });
    reads.fetchAnnotations.mockImplementationOnce(async () => {
      controller.abort();
      return [];
    });

    const result = await detect(reads, controller.signal);

    expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    expect(result).toEqual({ changes: [], errors: [] });
  });

  it("a read that fails because it was cancelled is not reported as an error", async () => {
    addTestSheet(ornate, { id: "sheet-a" });
    const controller = new AbortController();
    const reads = fakeCdfReads({});
    reads.fetchAnnotations.mockImplementation(async () => {
      controller.abort();
      throw new DOMException("Aborted", "AbortError");
    });

    expect(await detect(reads, controller.signal)).toEqual({ changes: [], errors: [] });
  });

  describe("rediff", () => {
    it("finds the changes again from what the last read returned, with no new read", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      hydrateTestBox(ornate, sheet, { edge: "kept" });
      const reads = fakeCdfReads({ [FILE]: [{ edge: "kept" }, { edge: "new", x: 0.6 }] });
      const source = createAnnotationUpdateSource(reads);
      const sheets = listBlueprintSheets(ornate);
      const signal = new AbortController().signal;
      const first = await source.detect({ ornate, blueprint: undefined, sheets, signal });
      expect(first.changes[0].groups.map((g) => g.id)).toEqual(["added"]);

      ornate.stage.findOne("#sheet-a-kept-shape-sheet-a")?.destroy();
      const again = source.rediff?.({ ornate, blueprint: undefined, sheets });

      expect(again?.changes[0].groups.map((g) => [g.id, g.rows.length])).toEqual([["added", 2]]);
      expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    });

    it("says nothing about sheets that were never read, couldn't be read or are still loading", async () => {
      addTestSheet(ornate, { id: "no-file", fileReference: false });
      const reads = fakeCdfReads({ "gone.pdf": [] });
      const source = createAnnotationUpdateSource(reads);
      const checked = addTestSheet(ornate, { id: "missing", file: "gone.pdf", x: 1200 });
      hydrateTestBox(ornate, checked, { edge: "box" });
      reads.fileExists.mockResolvedValue(false);
      const signal = new AbortController().signal;
      const first = await source.detect({
        ornate,
        blueprint: undefined,
        sheets: listBlueprintSheets(ornate),
        signal,
      });
      expect(errorsBySheet(first).missing).toBe(SHEET_CHECK_MESSAGES.missing);
      addTestSheet(ornate, { id: "later", x: 2400 });

      const again = source.rediff?.({
        ornate,
        blueprint: undefined,
        sheets: listBlueprintSheets(ornate),
      });

      // "missing" is not "all boxes removed", "later" was never read.
      expect(again).toEqual({ changes: [], errors: [] });
    });

    it("blocks the changes to locked boxes and applies only the accepted keys", async () => {
      const sheet = addTestSheet(ornate, { id: "sheet-a" });
      const locked = hydrateTestBox(ornate, sheet, { edge: "locked", x: 0.1 });
      hydrateTestBox(ornate, sheet, { edge: "free", x: 0.5 });
      locked.setAttr("locked", true);
      const source = createAnnotationUpdateSource(fakeCdfReads({ [FILE]: [] }));
      const result = await source.detect({
        ornate,
        blueprint: undefined,
        sheets: listBlueprintSheets(ornate),
        signal: new AbortController().signal,
      });

      const rows = result.changes[0].groups.flatMap((group) => group.rows);

      expect(rows.map((row) => [row.key, row.blocked !== undefined])).toEqual([
        ["sheet-a-free-shape-sheet-a", false],
        ["sheet-a-locked-shape-sheet-a", true],
      ]);
      ornate.history.rebase();
      const applied = result.changes[0].apply(
        { ornate, blueprint: undefined },
        new Set(["sheet-a-free-shape-sheet-a"])
      );
      expect(applied.removedKeys).toEqual(["sheet-a-free-shape-sheet-a"]);
      expect(ornate.stage.findOne("#sheet-a-locked-shape-sheet-a")).toBeDefined();
    });
  });
});

describe("describeAnnotationReadError", () => {
  it("tells missing access apart from other failures", () => {
    expect(describeAnnotationReadError({ status: 401 })).toBe(SHEET_CHECK_MESSAGES.noAccess);
    expect(describeAnnotationReadError({ code: 403 })).toBe(SHEET_CHECK_MESSAGES.noAccess);
    expect(describeAnnotationReadError({ status: 500 })).toBe(SHEET_CHECK_MESSAGES.failed);
    expect(describeAnnotationReadError("boom")).toBe(SHEET_CHECK_MESSAGES.failed);
    expect(describeAnnotationReadError(null)).toBe(SHEET_CHECK_MESSAGES.failed);
  });
});

describe("cdfFileExists", () => {
  it("looks the file node up in CDF", async () => {
    const client = createMockCogniteClient();
    const retrieve = vi
      .spyOn(client.instances, "retrieve")
      .mockResolvedValueOnce({ items: [{ space: "sp", externalId: "a.pdf" }] } as never)
      .mockResolvedValueOnce({ items: [] } as never);
    const exists = cdfFileExists(client);

    expect(await exists({ space: "sp", externalId: "a.pdf" })).toBe(true);
    expect(await exists({ space: "sp", externalId: "gone.pdf" })).toBe(false);
    expect(retrieve).toHaveBeenCalledWith({
      items: [{ instanceType: "node", space: "sp", externalId: "a.pdf" }],
    });
  });
});
