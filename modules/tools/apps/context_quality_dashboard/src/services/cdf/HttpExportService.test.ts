import type { HostAppAPI } from '@cognite/app-sdk';
import { describe, expect, it, vi } from 'vitest';

import { isBackendError } from './backendErrors';
import { HttpExportService } from './HttpExportService';

const host = {
  getBaseUrl: async () => 'https://cdf.example.test',
  getAccessToken: async () => 'token-1',
  getProject: async () => 'demo',
} as Partial<HostAppAPI> as HostAppAPI;

const RUN_1 = 'run-20261013T053425-c2326a';
const RUN_2 = 'run-20261014T040000-aaaaaa';

function service(fetchFn: typeof fetch) {
  return new HttpExportService({ getHostApi: () => host, fetchFn });
}

function file(dimension: string, run: string, part: number, last = false) {
  return {
    externalId: `cq-unlinked-${dimension}-${run}-${String(part).padStart(3, '0')}.xlsx`,
    metadata: { dimension, runId: run, file: String(part), ...(last ? { last: 'true' } : {}) },
  };
}

function listing(...pages: unknown[][]) {
  let call = 0;
  return vi.fn<typeof fetch>(async () => {
    const items = pages[call] ?? [];
    call += 1;
    return Response.json({ items, ...(call < pages.length ? { nextCursor: `c${call}` } : {}) });
  });
}

describe(HttpExportService.name, () => {
  describe('listUnlinkedFiles', () => {
    it('lists the files the export wrote, by their prefix, a thousand at a time', async () => {
      const fetchFn = listing([file('files', RUN_1, 1, true)]);

      await service(fetchFn).listUnlinkedFiles();

      const [url, init] = fetchFn.mock.calls[0] ?? [];
      expect(url).toBe('https://cdf.example.test/api/v1/projects/demo/files/list');
      expect(JSON.parse(String(init?.body))).toEqual({ filter: { externalIdPrefix: 'cq-unlinked-' }, limit: 1000 });
    });

    it('groups the files by dimension in the order of the dashboard, the parts in order', async () => {
      const fetchFn = listing([
        file('files', RUN_1, 1, true),
        file('configured', RUN_1, 1, true),
        file('asset-hierarchy', RUN_1, 2, true),
        file('asset-hierarchy', RUN_1, 1),
      ]);

      const groups = await service(fetchFn).listUnlinkedFiles();

      expect(groups.map((group) => group.dimension)).toEqual(['asset-hierarchy', 'files', 'configured']);
      expect(groups[0]?.files).toEqual([
        { externalId: `cq-unlinked-asset-hierarchy-${RUN_1}-001.xlsx`, part: 1 },
        { externalId: `cq-unlinked-asset-hierarchy-${RUN_1}-002.xlsx`, part: 2 },
      ]);
    });

    it('takes the newest run of a dimension that has all of its files', async () => {
      const fetchFn = listing([
        file('files', RUN_1, 1, true),
        file('files', RUN_2, 1), // a newer export that never wrote its last file
      ]);

      const groups = await service(fetchFn).listUnlinkedFiles();

      expect(groups).toEqual([{ dimension: 'files', files: [{ externalId: `cq-unlinked-files-${RUN_1}-001.xlsx`, part: 1 }] }]);
    });

    it('takes the newest run when each of them has all of its files', async () => {
      const fetchFn = listing([file('files', RUN_2, 1, true), file('files', RUN_1, 1, true)]);

      const groups = await service(fetchFn).listUnlinkedFiles();

      expect(groups[0]?.files).toEqual([{ externalId: `cq-unlinked-files-${RUN_2}-001.xlsx`, part: 1 }]);
    });

    it('reads every page of the listing', async () => {
      const fetchFn = listing([file('files', RUN_1, 1)], [file('files', RUN_1, 2, true)]);

      const groups = await service(fetchFn).listUnlinkedFiles();

      expect(groups[0]?.files.map((entry) => entry.part)).toEqual([1, 2]);
      expect(JSON.parse(String(fetchFn.mock.calls[1]?.[1]?.body))).toMatchObject({ cursor: 'c1' });
    });

    it('leaves out what the export did not write, such as the parts and the files of an older version', async () => {
      const fetchFn = listing([
        { externalId: `cq-unlinked-part-${RUN_1}-0000.csv`, metadata: { runId: RUN_1, piece: '0' } },
        { externalId: `cq-unlinked-${RUN_1}.xlsx`, metadata: { runId: RUN_1 } },
        { externalId: 'cq-unlinked-orphan.xlsx' },
        { externalId: `cq-unlinked-dim-files-${RUN_1}.csv`, metadata: { dimension: 'files', runId: RUN_1, sheets: '{}' } },
        file('files', RUN_1, 1, true),
      ]);

      const groups = await service(fetchFn).listUnlinkedFiles();

      expect(groups).toEqual([
        { dimension: 'files', files: [{ externalId: `cq-unlinked-files-${RUN_1}-001.xlsx`, part: 1 }] },
      ]);
    });

    it('answers nothing when the export wrote no file', async () => {
      await expect(service(listing([])).listUnlinkedFiles()).resolves.toEqual([]);
    });

    it('tells a missing permission from other failures', async () => {
      const denied = vi.fn<typeof fetch>(async () => new Response('{}', { status: 403 }));
      const broken = vi.fn<typeof fetch>(async () => new Response('{}', { status: 500 }));

      await expect(service(denied).listUnlinkedFiles()).rejects.toSatisfy(
        (e) => isBackendError(e) && e.kind === 'permission-denied'
      );
      await expect(service(broken).listUnlinkedFiles()).rejects.toSatisfy(
        (e) => isBackendError(e) && e.kind === 'request-failed'
      );
    });
  });

  describe('getDownloadUrl', () => {
    it('asks Files for a link to the file and returns it', async () => {
      const fetchFn = vi.fn<typeof fetch>(async () => Response.json({ items: [{ downloadUrl: 'https://dl/x' }] }));

      await expect(service(fetchFn).getDownloadUrl('cq-unlinked-files-r1-001.xlsx')).resolves.toBe('https://dl/x');

      const [url, init] = fetchFn.mock.calls[0] ?? [];
      expect(url).toBe('https://cdf.example.test/api/v1/projects/demo/files/downloadlink');
      expect(JSON.parse(String(init?.body))).toEqual({ items: [{ externalId: 'cq-unlinked-files-r1-001.xlsx' }] });
    });

    it('fails when Files gives no link, for example because the file was removed meanwhile', async () => {
      const fetchFn = vi.fn<typeof fetch>(
        async () => new Response(JSON.stringify({ error: { message: 'Files missing' } }), { status: 400 })
      );

      await expect(service(fetchFn).getDownloadUrl('gone.xlsx')).rejects.toSatisfy(
        (e) => isBackendError(e) && e.kind === 'request-failed'
      );
    });

    it('tells a missing permission from other failures', async () => {
      const denied = vi.fn<typeof fetch>(async () => new Response('{}', { status: 403 }));

      await expect(service(denied).getDownloadUrl('x.xlsx')).rejects.toSatisfy(
        (e) => isBackendError(e) && e.kind === 'permission-denied'
      );
    });
  });
});
