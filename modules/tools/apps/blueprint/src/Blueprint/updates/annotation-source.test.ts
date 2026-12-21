import type { CogniteOrnate } from "@/ornate/ornate";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { SHEET_CHECK_MESSAGES, createAnnotationUpdateSource } from "./annotation-source";
import { listBlueprintSheets } from "./sheets";
import { addTestSheet, createTestCanvas, fakeCdfReads, hydrateTestBox } from "./test-fixtures";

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

  it("reads each file once for all pages and reports per-page changes", async () => {
    const page1 = addTestSheet(ornate, { id: "page-1", split: true, pageNumber: 1 });
    addTestSheet(ornate, { id: "page-2", split: true, pageNumber: 2, x: 1200 });
    hydrateTestBox(ornate, page1, { edge: "kept" });
    const reads = fakeCdfReads({ [FILE]: [{ edge: "kept" }, { edge: "new-on-2", page: 2 }] });

    const result = await createAnnotationUpdateSource(reads).detect({
      ornate,
      blueprint: undefined,
      sheets: listBlueprintSheets(ornate),
      signal: new AbortController().signal,
    });

    expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    expect(result.changes.map((c) => c.sheetId)).toEqual(["page-2"]);
    expect(result.errors).toEqual([]);
  });

  it("reports unreadable sheets without fetching", async () => {
    addTestSheet(ornate, { id: "no-file", fileReference: false });
    addTestSheet(ornate, { id: "unreadable", loaded: false, file: "broken.pdf" });
    const reads = fakeCdfReads({});

    const result = await createAnnotationUpdateSource(reads).detect({
      ornate,
      blueprint: undefined,
      sheets: listBlueprintSheets(ornate),
      signal: new AbortController().signal,
    });

    expect(Object.fromEntries(result.errors.map((e) => [e.sheetId, e.message]))).toEqual({
      "no-file": SHEET_CHECK_MESSAGES.noFile,
      unreadable: SHEET_CHECK_MESSAGES.unreadable,
    });
    expect(reads.fetchAnnotations).not.toHaveBeenCalled();
  });
});
