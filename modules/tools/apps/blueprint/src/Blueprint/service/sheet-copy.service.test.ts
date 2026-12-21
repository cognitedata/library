import { clearFileDataCache, getFileFromCDF } from "@/ornate/shapes/file-url/cdf";
import { sheetCopyView } from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  copyReference,
  ensureSheetCopy,
  latestSource,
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
  const { client, api } = setup();
  const source = (await readSource(client, ref))!;
  let finish!: () => void;
  api.files.upload.mockReturnValue(
    new Promise<void>((resolve) => {
      finish = resolve;
    })
  );
  const work = ensureSheetCopy(client, source);
  expect(ensureSheetCopy(client, { ...source })).toBe(work);
  await vi.waitFor(() => expect(api.files.upload).toHaveBeenCalledTimes(1));
  expect(api.instances.upsert).toHaveBeenCalledTimes(1);
  finish();
  const copy = await work;
  expect(copy).toEqual(copyReference(source));
  expect(api.instances.upsert).toHaveBeenCalledWith(
    expect.objectContaining({ autoCreateDirectRelations: false })
  );
});

it("picks numeric revision 10 across pages and rejects stale version on copy", async () => {
  const { client, api, uploaded } = setup();
  const original = (await readSource(client, ref))!;
  api.instances.list
    .mockResolvedValueOnce({ items: [{ externalId: "A_Rev9.pdf" }], nextCursor: "next" })
    .mockResolvedValueOnce({
      items: [{ externalId: "AB_Rev20.pdf" }, { externalId: "A_Rev10.pdf" }],
    });
  expect((await latestSource(client, original)).reference.externalId).toBe("A_Rev10.pdf");
  uploaded.uploadedTime++;
  await expect(ensureSheetCopy(client, original)).rejects.toThrow("version changed");
});

it("stops copying for the session after a 403 permission refusal", async () => {
  const { client, api } = setup();
  api.files.upload.mockRejectedValue({ status: 403 });
  const first = (await readSource(client, ref))!;
  const second = (await readSource(client, { ...ref, externalId: "B_Rev1.pdf" }))!;
  await expect(ensureSheetCopy(client, first)).rejects.toMatchObject({ status: 403 });
  expect(sheetCopiesDenied(client)).toBe(true);
  await expect(ensureSheetCopy(client, second)).rejects.toThrow("not permitted");
});

describe("drawing from a copy", () => {
  it("falls back to the source when the copy answers 404", async () => {
    const { client, api } = setup();
    api.files.getDownloadUrls.mockImplementation(
      async ([item]: { instanceId?: { externalId: string } }[]) => {
        if (item.instanceId?.externalId !== ref.externalId) throw { status: 404, code: 404 };
        return [{ downloadUrl: "signed-source" }];
      }
    );
    const data = await getFileFromCDF(client)({
      ...config,
      sheetCopyReference: { ...ref, externalId: "sheet-copy-x" },
    });
    expect(data).toBeInstanceOf(ArrayBuffer);
    expect(api.files.getDownloadUrls).toHaveBeenLastCalledWith([
      { instanceId: { space: ref.space, externalId: ref.externalId } },
    ]);
  });
});
