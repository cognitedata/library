import { clearFileDataCache } from "@/ornate/shapes/file-url/cdf";
import { sheetCopyView } from "@/ornate/shapes/file-url/sheet-copy-view";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { listSheetsMissingCopy, maintainSheetCopies } from "./sheet-copy-maintenance";
import { listBlueprintSheets } from "./sheets";
import { addTestSheet, createTestCanvas } from "./test-fixtures";

function setup() {
  const api = {
    project: "p",
    post: vi.fn().mockResolvedValue({ data: { items: [{ uploadUrl: "https://upload/x" }] } }),
    views: { retrieve: vi.fn().mockResolvedValue({ items: [sheetCopyView] }) },
    files: {
      retrieve: vi.fn(async ([key]: { instanceId?: { externalId: string } }[]) =>
        key.instanceId?.externalId.startsWith("sheet-copy-")
          ? []
          : [{ uploaded: true, uploadedTime: 1000, name: "x.pdf", id: 1 }]
      ),
      upload: vi.fn(async () => {}),
      getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "signed" }]),
    },
    instances: {
      retrieve: vi.fn().mockResolvedValue({ items: [] }),
      upsert: vi.fn(),
      list: vi.fn().mockResolvedValue({ items: [] }),
    },
  };
  // `files.upload` stands for the PUT of the bytes to the copy node's upload link.
  const fetchMock = vi.fn(async (_url: string, init?: { method?: string }) => {
    if (init?.method === "PUT") await api.files.upload();
    return { ok: true, arrayBuffer: async () => new ArrayBuffer(4) };
  });
  vi.stubGlobal("fetch", fetchMock);
  return { api, fetchMock, client: api as unknown as CogniteClient };
}

describe("maintainSheetCopies", () => {
  let ornate: ReturnType<typeof createTestCanvas>;
  beforeEach(() => {
    ornate = createTestCanvas("maintenance-host");
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    clearFileDataCache();
    vi.unstubAllGlobals();
  });

  it("stops downloading and uploading on later opens after a permission refusal", async () => {
    const { api, fetchMock, client } = setup();
    api.files.upload.mockRejectedValue({ status: 403 });
    addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" });
    addTestSheet(ornate, { id: "s2", file: "b_Rev1.pdf" });
    const open = async () => {
      clearFileDataCache();
      const stop = maintainSheetCopies(client, ornate, true, vi.fn());
      await vi.waitFor(() => expect(api.views.retrieve).toHaveBeenCalled());
      await new Promise((resolve) => setTimeout(resolve, 30));
      stop();
    };

    await open();
    const uploads = api.files.upload.mock.calls.length;
    const downloads = fetchMock.mock.calls.length;
    expect(uploads).toBeGreaterThan(0);
    await open();
    await open();

    expect(api.files.upload.mock.calls.length).toBe(uploads);
    expect(fetchMock.mock.calls.length).toBe(downloads);
  });

  it("copies at most two sheets at a time", async () => {
    const { api, client } = setup();
    let active = 0;
    let peak = 0;
    api.files.upload.mockImplementation(async () => {
      active++;
      peak = Math.max(peak, active);
      await new Promise((resolve) => setTimeout(resolve, 20));
      active--;
    });
    for (let i = 0; i < 8; i++) addTestSheet(ornate, { id: `s${i}`, file: `f${i}_Rev1.pdf` });

    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(() => expect(api.files.upload).toHaveBeenCalledTimes(8), { timeout: 2000 });
    stop();

    expect(peak).toBe(2);
  });

  it("tells viewers when a sheet's original is gone, without copying anything", async () => {
    const { api, client } = setup();
    api.files.retrieve.mockResolvedValue([]);
    const notify = vi.fn();
    addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" }).setAttr("sheetCopyReference", {
      space: "sp",
      externalId: "sheet-copy-1",
    });
    addTestSheet(ornate, { id: "s2", file: "b_Rev1.pdf" });

    const stop = maintainSheetCopies(client, ornate, false, notify);
    await vi.waitFor(() => expect(notify).toHaveBeenCalledTimes(1));
    stop();

    expect(api.files.upload).not.toHaveBeenCalled();
  });
});

describe("sheet copy diagnostics and visibility", () => {
  let ornate: ReturnType<typeof createTestCanvas>;
  beforeEach(() => {
    ornate = createTestCanvas("maintenance-diag");
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    clearFileDataCache();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });
  const settle = () => new Promise((resolve) => setTimeout(resolve, 40));

  it("lists sheets with a source file but no copy", () => {
    const withCopy = addTestSheet(ornate, { id: "a", file: "a_Rev1.pdf" });
    withCopy.setAttr("sheetCopyReference", { space: "sp", externalId: "sheet-copy-1" });
    addTestSheet(ornate, { id: "b", file: "b_Rev1.pdf" });
    addTestSheet(ornate, { id: "c", file: "c_Rev1.pdf", fileReference: false });
    expect(listSheetsMissingCopy(listBlueprintSheets(ornate)).map((s) => s.id)).toEqual(["b"]);
    expect(listSheetsMissingCopy([])).toEqual([]);
  });

  it("shows one notice for a refused editor and makes no further attempts", async () => {
    const { api, client } = setup();
    api.files.upload.mockRejectedValue({ status: 403 });
    addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" });
    addTestSheet(ornate, { id: "s2", file: "b_Rev1.pdf" });
    const denied = vi.fn();
    const stop = maintainSheetCopies(client, ornate, true, vi.fn(), denied);
    await vi.waitFor(() => expect(denied).toHaveBeenCalled());
    await settle();
    stop();
    expect(denied).toHaveBeenCalledTimes(1);
    const puts = api.files.upload.mock.calls.length;
    const again = maintainSheetCopies(client, ornate, true, vi.fn(), denied);
    await settle();
    again();
    expect(api.files.upload.mock.calls.length).toBe(puts);
  });

  it("logs a missing source file and makes no copy", async () => {
    const { api, client } = setup();
    api.files.retrieve.mockResolvedValue([]);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    addTestSheet(ornate, { id: "s1", file: "gone_Rev1.pdf" });
    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(() =>
      expect(warn).toHaveBeenCalledWith(
        "[sheet-copies]",
        "Source file not found; no sheet copy made",
        expect.objectContaining({ sheet: "gone_Rev1.pdf", file: "gone_Rev1.pdf" })
      )
    );
    stop();
    expect(api.files.upload).not.toHaveBeenCalled();
  });

  it("logs the sheet, file and reason when copying fails", async () => {
    const { api, client } = setup();
    api.files.upload.mockRejectedValue({ status: 500, message: "boom" });
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" });
    const denied = vi.fn();
    const stop = maintainSheetCopies(client, ornate, true, vi.fn(), denied);
    await vi.waitFor(() =>
      expect(warn).toHaveBeenCalledWith(
        "[sheet-copies]",
        "Sheet copy not saved",
        expect.objectContaining({ sheet: "a_Rev1.pdf", file: "a_Rev1.pdf", status: 500 })
      )
    );
    stop();
    expect(denied).not.toHaveBeenCalled();
  });

  it("gives viewers no attempts and no notice", async () => {
    const { api, client } = setup();
    addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" });
    const denied = vi.fn();
    const stop = maintainSheetCopies(client, ornate, false, vi.fn(), denied);
    await settle();
    stop();
    expect(api.files.upload).not.toHaveBeenCalled();
    expect(api.instances.upsert).not.toHaveBeenCalled();
    expect(denied).not.toHaveBeenCalled();
  });

  it("shares one copy between split pages and saves it without marking a user edit", async () => {
    const { api, client } = setup();
    const edited = vi.fn();
    ornate.history.setUserEditListener(edited);
    const one = addTestSheet(ornate, { id: "p1", file: "a_Rev1.pdf", split: true, pageNumber: 1 });
    const two = addTestSheet(ornate, { id: "p2", file: "a_Rev1.pdf", split: true, pageNumber: 2 });
    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(() => {
      expect(one.attrs.sheetCopyReference).toBeDefined();
      expect(two.attrs.sheetCopyReference).toBeDefined();
    });
    stop();
    expect(one.attrs.sheetCopyReference).toEqual(two.attrs.sheetCopyReference);
    expect(api.files.upload).toHaveBeenCalledTimes(1);
    expect(edited).not.toHaveBeenCalled();
  });

  it("copies every page of a split sheet even when the canvas is briefly read-only", async () => {
    // Right after load the canvas can be read-only for a moment; pages inspected
    // then were skipped for good, so only one of seven pages got its copy.
    const { api, client } = setup();
    const pages = Array.from({ length: 7 }, (_, i) =>
      addTestSheet(ornate, { id: `p${i}`, file: "a_Rev1.pdf", split: true, pageNumber: i + 1 })
    );
    ornate.setReadOnly(true);
    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(() => expect(api.files.retrieve).toHaveBeenCalled());
    await settle();
    ornate.setReadOnly(false);
    await vi.waitFor(
      () => expect(pages.filter((page) => page.attrs.sheetCopyReference)).toHaveLength(7),
      { timeout: 4000 }
    );
    stop();
    expect(api.files.upload).toHaveBeenCalledTimes(1);
  });

  it("copies every page even when an export clones the sheets' attributes meanwhile", async () => {
    // Every export deep-clones node attrs (unsealNodeAttrsForKonvaExport), so fileReference is a
    // new, equal object afterwards; an identity check dropped all pages but the first for good.
    const { api, client } = setup();
    const pages = Array.from({ length: 7 }, (_, i) =>
      addTestSheet(ornate, { id: `p${i}`, file: "a_Rev1.pdf", split: true, pageNumber: i + 1 })
    );
    const read = api.files.retrieve.getMockImplementation();
    api.files.retrieve.mockImplementation(async (...args) => {
      ornate.export();
      return read?.(...args) ?? [];
    });
    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(
      () => expect(pages.filter((page) => page.attrs.sheetCopyReference)).toHaveLength(7),
      { timeout: 4000 }
    );
    stop();
  });

  it("makes no new copy when the blueprint is opened again", async () => {
    const { api, client } = setup();
    const sheet = addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" });
    const open = async () => {
      const stop = maintainSheetCopies(client, ornate, true, vi.fn());
      await settle();
      stop();
    };
    await open();
    expect(sheet.attrs.sheetCopyReference).toBeDefined();
    const writes = api.instances.upsert.mock.calls.length;
    await open();
    expect(api.instances.upsert.mock.calls.length).toBe(writes);
  });
});
