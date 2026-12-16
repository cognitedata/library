import { ensureSheetCopy, readSource } from "@/Blueprint/service/sheet-copy.service";
import { clearFileDataCache, getFileFromCDF } from "@/ornate/shapes/file-url/cdf";
import { sheetCopyView } from "@/ornate/shapes/file-url/sheet-copy-view";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, expect, it, vi } from "vitest";

/**
 * A strict model of CDF files for core data model files: a CogniteFile node has content only after
 * its upload link (addressed by instanceId) was used; a classic file uploaded under the same
 * externalId is a different file that no instanceId lookup can see.
 */
const source = { space: "drawings", externalId: "A_Rev2.pdf", view: sheetCopyView };
const sourceBytes = new Uint8Array([1, 2, 3, 4]).buffer;
const key = (r: { space: string; externalId: string }) => `${r.space}/${r.externalId}`;

function fakeCdf() {
  const log: string[] = [];
  const nodes = new Map<string, { sheetCopy: boolean }>();
  const content = new Map<string, ArrayBuffer>();
  const classic = new Set<string>();
  type Item = { instanceId?: { space: string; externalId: string }; externalId?: string };
  const api = {
    project: "p",
    views: { retrieve: vi.fn().mockResolvedValue({ items: [sheetCopyView] }) },
    files: {
      retrieve: vi.fn(async (items: Item[]) =>
        items.flatMap(({ instanceId, externalId }) => {
          if (instanceId && key(instanceId) === key(source))
            return [{ id: 1, name: "A.pdf", uploaded: true, uploadedTime: 1000 }];
          if (instanceId && nodes.has(key(instanceId)))
            return [{ id: 2, name: "A.pdf", uploaded: content.has(key(instanceId)) }];
          if (externalId && classic.has(externalId))
            return [{ id: 3, name: "A.pdf", uploaded: true }];
          return [];
        })
      ),
      upload: vi.fn(async ({ externalId }: { externalId: string }) => {
        log.push("classic-upload");
        classic.add(externalId);
      }),
      getDownloadUrls: vi.fn(async ([item]: Item[]) => {
        if (item.instanceId && key(item.instanceId) === key(source))
          return [{ downloadUrl: "dl:source" }];
        if (item.instanceId && content.has(key(item.instanceId)))
          return [{ downloadUrl: `dl:${key(item.instanceId)}` }];
        throw { status: 400, code: 400 };
      }),
    },
    post: vi.fn(async (_path: string, { data }: { data: { items: Item[] } }) => {
      const id = data.items[0].instanceId;
      if (!id || !nodes.has(key(id))) throw { status: 400 };
      log.push("uploadlink");
      return { data: { items: [{ uploadUrl: `up:${key(id)}` }] } };
    }),
    instances: {
      upsert: vi.fn(
        async ({
          items,
        }: { items: { space: string; externalId: string; sources: unknown[] }[] }) => {
          for (const item of items) {
            const withCopy = item.sources.length > 1;
            log.push(withCopy ? "node+copy-properties" : "node");
            nodes.set(key(item), {
              sheetCopy: withCopy || Boolean(nodes.get(key(item))?.sheetCopy),
            });
          }
        }
      ),
      retrieve: vi.fn(async ({ items }: { items: { space: string; externalId: string }[] }) => ({
        items: items.filter((i) => nodes.get(key(i))?.sheetCopy),
      })),
      list: vi.fn().mockResolvedValue({ items: [] }),
    },
  };
  const fetchMock = vi.fn(async (url: string, init?: { method?: string; body?: Blob }) => {
    if (init?.method === "PUT") {
      log.push("put");
      content.set(url.slice(3), await init.body!.arrayBuffer());
      return { ok: true };
    }
    const bytes = url === "dl:source" ? sourceBytes : content.get(url.slice(3));
    return bytes ? { ok: true, arrayBuffer: async () => bytes } : { ok: false, status: 404 };
  });
  vi.stubGlobal("fetch", fetchMock);
  return { api, client: api as unknown as CogniteClient, log, nodes, content, classic, fetchMock };
}

afterEach(() => {
  clearFileDataCache();
  vi.unstubAllGlobals();
});

const sheetConfig = (copy: InstanceReference) => ({
  id: "s",
  type: "FILE_URL" as const,
  getURLFunc: vi.fn(),
  fileReference: source,
  sheetCopyReference: copy,
});

it("saves the copy's content on its CogniteFile node (addressable by instanceId), node first", async () => {
  const cdf = fakeCdf();
  const copy = await ensureSheetCopy(cdf.client, (await readSource(cdf.client, source))!);
  expect(cdf.log).toEqual(["node", "uploadlink", "put", "node+copy-properties"]);
  expect(cdf.classic.size).toBe(0);
  const [file] = await cdf.client.files.retrieve([{ instanceId: copy }]);
  expect(file.uploaded).toBe(true);
  // The app's read path: the sheet is drawn from the copy, not from a fallback to the source.
  clearFileDataCache();
  cdf.api.files.getDownloadUrls.mockClear();
  await getFileFromCDF(cdf.client)(sheetConfig(copy));
  expect(cdf.api.files.getDownloadUrls).toHaveBeenCalledTimes(1);
  expect(cdf.api.files.getDownloadUrls.mock.calls[0][0]).toEqual([
    { instanceId: { space: copy.space, externalId: copy.externalId } },
  ]);
  expect(cdf.fetchMock).toHaveBeenLastCalledWith(`dl:${key(copy)}`);
});

it("does not upload again when the copy already exists", async () => {
  const cdf = fakeCdf();
  const src = (await readSource(cdf.client, source))!;
  await ensureSheetCopy(cdf.client, src);
  cdf.log.length = 0;
  await ensureSheetCopy(cdf.client, src);
  expect(cdf.log).toEqual([]);
});

it("retries a copy whose node was created but whose upload failed", async () => {
  const cdf = fakeCdf();
  const src = (await readSource(cdf.client, source))!;
  cdf.api.post.mockRejectedValueOnce({ status: 500 });
  await expect(ensureSheetCopy(cdf.client, src)).rejects.toBeDefined();
  expect(cdf.nodes.size).toBe(1);
  expect(cdf.content.size).toBe(0);
  const copy = await ensureSheetCopy(cdf.client, src);
  expect(cdf.content.has(key(copy))).toBe(true);
  expect(cdf.nodes.get(key(copy))?.sheetCopy).toBe(true);
});

it("repairs a copy an older build left as a node plus a classic file without content", async () => {
  const cdf = fakeCdf();
  const src = (await readSource(cdf.client, source))!;
  const first = await ensureSheetCopy(cdf.client, src);
  cdf.content.clear();
  cdf.classic.add(first.externalId);
  const repaired = await ensureSheetCopy(cdf.client, src);
  expect(repaired).toEqual(first);
  expect(cdf.content.has(key(first))).toBe(true);
});
