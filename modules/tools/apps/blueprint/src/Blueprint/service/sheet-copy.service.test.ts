import { clearFileDataCache, getFileFromCDF } from "@/ornate/shapes/file-url/cdf";
import {
  SHEET_COPY_PROBE_RETRY_MS,
  sheetCopiesEnabled,
  sheetCopyView,
} from "@/ornate/shapes/file-url/sheet-copy-view";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  MAX_CONCURRENT_COPIES,
  copyReference,
  ensureSheetCopy,
  latestSource,
  newerUpload,
  readSource,
  sheetCopiesDenied,
} from "./sheet-copy.service";

const ref = { space: "drawings", externalId: "A_Rev2.pdf", view: sheetCopyView };
const config = { id: "sheet", type: "FILE_URL" as const, getURLFunc: vi.fn(), fileReference: ref };
function setup() {
  const uploaded = { uploaded: true, uploadedTime: 1000, name: ref.externalId };
  const retrieve = vi.fn(async ([{ instanceId }]: { instanceId?: { space: string } }[]) =>
    instanceId?.space === ref.space ? [uploaded] : []
  );
  const api = {
    project: "p",
    post: vi.fn().mockResolvedValue({ data: { items: [{ uploadUrl: "https://upload/x" }] } }),
    views: { retrieve: vi.fn().mockResolvedValue({ items: [sheetCopyView] }) },
    files: {
      retrieve,
      upload: vi.fn(),
      getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "signed" }]),
    },
    instances: {
      list: vi.fn(),
      upsert: vi.fn(),
      retrieve: vi.fn().mockResolvedValue({ items: [{}] }),
    },
  };
  // `files.upload` stands for the PUT of the bytes to the copy node's upload link.
  vi.stubGlobal(
    "fetch",
    vi.fn(async (_url: string, init?: { method?: string }) => {
      if (init?.method === "PUT") await api.files.upload();
      return { ok: true, arrayBuffer: async () => new ArrayBuffer(4) };
    })
  );
  return { api, uploaded, client: api as unknown as CogniteClient };
}
afterEach(() => {
  clearFileDataCache();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});
it("deduplicates concurrent copies and only resolves once the content upload completes", async () => {
  const { client, api, uploaded } = setup();
  const source = (await readSource(client, ref))!;
  let finish!: () => void;
  api.files.upload.mockReturnValue(
    new Promise<void>((resolve) => {
      finish = resolve;
    })
  );
  const work = ensureSheetCopy(client, source);
  expect(ensureSheetCopy(client, { ...source })).toBe(work);
  let ready = false;
  void work.then(() => {
    ready = true;
  });
  await vi.waitFor(() => expect(api.files.upload).toHaveBeenCalledTimes(1));
  // The node comes first, without the copy properties that mark the copy as done.
  expect(api.instances.upsert).toHaveBeenCalledTimes(1);
  expect(api.instances.upsert.mock.calls[0][0].items[0].sources).toHaveLength(1);
  expect(ready).toBe(false);
  finish();
  const copy = await work;
  expect(copy).toEqual(copyReference(source));
  expect(api.instances.upsert.mock.calls[1][0].items[0].sources[1].properties).toMatchObject({
    sourceFile: { space: ref.space, externalId: ref.externalId },
    sourceVersion: source.version,
  });
  api.files.retrieve.mockResolvedValue([uploaded]);
  expect(await ensureSheetCopy(client, source)).toEqual(copy);
  expect(api.files.upload).toHaveBeenCalledTimes(1);
  expect(api.instances.upsert).toHaveBeenCalledWith(
    expect.objectContaining({ autoCreateDirectRelations: false })
  );
  await getFileFromCDF(client)({ ...config, sheetCopyReference: copy });
  expect(api.files.getDownloadUrls).toHaveBeenLastCalledWith([
    { instanceId: { space: copy.space, externalId: copy.externalId } },
  ]);
});
it("orders letter revisions without mixing letter and numeric series", async () => {
  const { client, api } = setup();
  const original = (await readSource(client, { ...ref, externalId: "A_RevZ.pdf" }))!;
  api.instances.list.mockResolvedValue({
    items: [{ externalId: "A_RevAA.pdf" }, { externalId: "A_Rev99.pdf" }],
  });
  expect((await latestSource(client, original)).reference.externalId).toBe("A_RevAA.pdf");
});
it("caches a failed capability probe and ignores persisted copy attrs", async () => {
  const { client, api } = setup();
  api.views.retrieve.mockRejectedValue({ status: 403 });
  expect(await sheetCopiesEnabled(client)).toBe(false);
  await getFileFromCDF(client)({
    ...config,
    sheetCopyReference: { ...ref, externalId: "ignored" },
  });
  expect(api.views.retrieve).toHaveBeenCalledTimes(1);
  expect(api.files.getDownloadUrls).toHaveBeenCalledWith([
    { instanceId: { space: ref.space, externalId: ref.externalId } },
  ]);
});
it("picks numeric revision 10 across pages and distinct copies for re-uploads", async () => {
  const { client, api, uploaded } = setup();
  const original = (await readSource(client, ref))!;
  api.instances.list
    .mockResolvedValueOnce({ items: [{ externalId: "A_Rev9.pdf" }], nextCursor: "next" })
    .mockResolvedValueOnce({
      items: [{ externalId: "AB_Rev20.pdf" }, { externalId: "A_Rev10.pdf" }],
    });
  const latest = await latestSource(client, original);
  expect(latest.reference.externalId).toBe("A_Rev10.pdf");
  uploaded.uploadedTime++;
  const newer = (await readSource(client, ref))!;
  expect(newerUpload(newer, original.version)).toBe(true);
  expect(newerUpload(original, newer.version)).toBe(false);
  expect(copyReference(newer)).not.toEqual(copyReference(original));
  expect(copyReference(newer)).not.toEqual(
    copyReference({ ...newer, reference: { ...ref, space: "other" } })
  );
  await expect(ensureSheetCopy(client, original)).rejects.toThrow("version changed");
  expect(api.instances.upsert).not.toHaveBeenCalled();
});

it("asks the views API for exactly space, externalId and version", async () => {
  const { client, api } = setup();
  expect(await sheetCopiesEnabled(client)).toBe(true);
  expect(api.views.retrieve).toHaveBeenCalledTimes(1);
  expect(api.views.retrieve.mock.calls[0][0]).toStrictEqual([
    { space: sheetCopyView.space, externalId: sheetCopyView.externalId, version: "v1" },
  ]);
});
it("does not remember a 400 or other failure as 'not deployed', but does remember 404 and a missing view", async () => {
  const now = vi.spyOn(Date, "now");
  now.mockReturnValue(1_000_000);
  const { client, api } = setup();
  api.views.retrieve.mockRejectedValueOnce({ status: 400 });
  expect(await sheetCopiesEnabled(client)).toBe(false);
  expect(await sheetCopiesEnabled(client)).toBe(false);
  expect(api.views.retrieve).toHaveBeenCalledTimes(1);
  now.mockReturnValue(1_000_000 + SHEET_COPY_PROBE_RETRY_MS + 1);
  expect(await sheetCopiesEnabled(client)).toBe(true);
  expect(await sheetCopiesEnabled(client)).toBe(true);
  expect(api.views.retrieve).toHaveBeenCalledTimes(2);

  for (const answer of [Promise.reject({ status: 404 }), Promise.resolve({ items: [] })]) {
    const other = setup();
    other.api.views.retrieve.mockReturnValue(answer);
    expect(await sheetCopiesEnabled(other.client)).toBe(false);
    now.mockReturnValue(1_000_000 + 10 * SHEET_COPY_PROBE_RETRY_MS);
    expect(await sheetCopiesEnabled(other.client)).toBe(false);
    expect(other.api.views.retrieve).toHaveBeenCalledTimes(1);
  }
});
it("stops copying for the session after a permission refusal: no further download or upload", async () => {
  const { client, api } = setup();
  api.files.upload.mockRejectedValue({ status: 403 });
  const first = (await readSource(client, ref))!;
  const second = (await readSource(client, { ...ref, externalId: "B_Rev1.pdf" }))!;
  expect(sheetCopiesDenied(client)).toBe(false);
  await expect(ensureSheetCopy(client, first)).rejects.toMatchObject({ status: 403 });
  expect(sheetCopiesDenied(client)).toBe(true);
  const fetchMock = vi.mocked(fetch);
  fetchMock.mockClear();
  api.files.upload.mockClear();
  await expect(ensureSheetCopy(client, second)).rejects.toThrow("not permitted");
  expect(fetchMock).not.toHaveBeenCalled();
  expect(api.files.upload).not.toHaveBeenCalled();
});
it("does not treat a server error as a refusal", async () => {
  const { client, api } = setup();
  api.files.upload.mockRejectedValue({ status: 500 });
  await expect(ensureSheetCopy(client, (await readSource(client, ref))!)).rejects.toBeDefined();
  expect(sheetCopiesDenied(client)).toBe(false);
});
it("copies at most two sheets at a time", async () => {
  const { client, api } = setup();
  let active = 0;
  let peak = 0;
  api.files.upload.mockImplementation(async () => {
    active++;
    peak = Math.max(peak, active);
    await new Promise((resolve) => setTimeout(resolve, 10));
    active--;
  });
  const sources = await Promise.all(
    Array.from({ length: 6 }, (_, i) => readSource(client, { ...ref, externalId: `A_Rev${i}.pdf` }))
  );
  await Promise.all(sources.map((source) => ensureSheetCopy(client, source!)));
  expect(api.files.upload).toHaveBeenCalledTimes(6);
  expect(peak).toBe(MAX_CONCURRENT_COPIES);
  expect(MAX_CONCURRENT_COPIES).toBe(2);
});
it("frees its copy slot when a copy fails", async () => {
  const { client, api } = setup();
  api.files.upload.mockRejectedValue({ status: 500 });
  const sources = await Promise.all(
    Array.from({ length: 4 }, (_, i) => readSource(client, { ...ref, externalId: `A_Rev${i}.pdf` }))
  );
  const results = await Promise.allSettled(
    sources.map((source) => ensureSheetCopy(client, source!))
  );
  expect(results.every((result) => result.status === "rejected")).toBe(true);
  api.files.upload.mockResolvedValue(undefined);
  const fresh = (await readSource(client, { ...ref, externalId: "A_Rev9.pdf" }))!;
  await expect(ensureSheetCopy(client, fresh)).resolves.toEqual(copyReference(fresh));
});
describe("drawing from a copy", () => {
  const copy = { ...ref, externalId: "sheet-copy-x" };
  it.each([403, 404, 400])("falls back to the source when the copy answers %i", async (status) => {
    const { client, api } = setup();
    api.files.getDownloadUrls.mockImplementation(
      async ([item]: { instanceId?: { externalId: string } }[]) => {
        if (item.instanceId?.externalId !== ref.externalId) throw { status, code: status };
        return [{ downloadUrl: "signed-source" }];
      }
    );
    const data = await getFileFromCDF(client)({ ...config, sheetCopyReference: copy });
    expect(data).toBeInstanceOf(ArrayBuffer);
    expect(api.files.getDownloadUrls).toHaveBeenCalledTimes(3);
    expect(api.files.getDownloadUrls).toHaveBeenLastCalledWith([
      { instanceId: { space: ref.space, externalId: ref.externalId } },
    ]);
  });
  it("falls back when the copy's content can't be fetched", async () => {
    const { client } = setup();
    vi.mocked(fetch).mockResolvedValueOnce({ ok: false, status: 500 } as Response);
    await expect(
      getFileFromCDF(client)({ ...config, sheetCopyReference: copy })
    ).resolves.toBeInstanceOf(ArrayBuffer);
    expect(fetch).toHaveBeenCalledTimes(2);
  });
  it("only fails when the source can't be read either", async () => {
    const { client, api } = setup();
    api.files.getDownloadUrls.mockRejectedValue({ status: 403, code: 403 });
    await expect(getFileFromCDF(client)({ ...config, sheetCopyReference: copy })).rejects.toThrow(
      "Permission denied"
    );
  });
  it("does not retry the source when the sheet has no copy", async () => {
    const { client, api } = setup();
    api.files.getDownloadUrls.mockRejectedValue({ status: 403, code: 403 });
    await expect(getFileFromCDF(client)(config)).rejects.toThrow("Permission denied");
    expect(api.files.getDownloadUrls).toHaveBeenCalledTimes(1);
  });
});
