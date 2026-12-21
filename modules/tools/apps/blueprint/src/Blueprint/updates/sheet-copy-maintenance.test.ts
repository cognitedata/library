import { clearFileDataCache } from "@/ornate/shapes/file-url/cdf";
import { sheetCopyView } from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { maintainSheetCopies } from "./sheet-copy-maintenance";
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

  it("stops copying after a 403 permission refusal", async () => {
    const { api, fetchMock, client } = setup();
    api.files.upload.mockRejectedValue({ status: 403 });
    addTestSheet(ornate, { id: "s1", file: "a_Rev1.pdf" });
    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(() => expect(api.files.upload).toHaveBeenCalled());
    stop();
    const uploads = api.files.upload.mock.calls.length;
    const downloads = fetchMock.mock.calls.length;

    clearFileDataCache();
    const stop2 = maintainSheetCopies(client, ornate, true, vi.fn());
    await new Promise((r) => setTimeout(r, 30));
    stop2();
    expect(api.files.upload.mock.calls.length).toBe(uploads);
    expect(fetchMock.mock.calls.length).toBe(downloads);
  });

  it("copies at most two sheets concurrently", async () => {
    const { api, client } = setup();
    let active = 0;
    let peak = 0;
    api.files.upload.mockImplementation(async () => {
      active++;
      peak = Math.max(peak, active);
      await new Promise((r) => setTimeout(r, 15));
      active--;
    });
    for (let i = 0; i < 6; i++) addTestSheet(ornate, { id: `s${i}`, file: `f${i}_Rev1.pdf` });
    const stop = maintainSheetCopies(client, ornate, true, vi.fn());
    await vi.waitFor(() => expect(api.files.upload).toHaveBeenCalledTimes(6), { timeout: 2000 });
    stop();
    expect(peak).toBe(2);
  });
});
