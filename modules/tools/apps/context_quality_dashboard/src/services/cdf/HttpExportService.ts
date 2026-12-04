import type { HostAppAPI } from '@cognite/app-sdk';

import type { ExportService, UnlinkedFile, UnlinkedFileGroup } from '../ExportService';

import { apiMessage, BackendError, networkFailure } from './backendErrors';
import { fetchWithBackoff } from './fetchWithBackoff';
import { resolveHost, type HostConnection } from './hostRequest';

type HttpExportServiceDeps = {
  getHostApi: () => HostAppAPI | null;
  fetchFn: typeof fetch;
};

/** What the export names its files after: `cq-unlinked-{dimension}-{runId}-{number}.xlsx`. */
const FILE_PREFIX = 'cq-unlinked-';
const PAGE = 1000;
/** The dimensions in the order of the dashboard, then the configured links. */
const DIMENSION_ORDER = [
  'asset-hierarchy',
  'equipment-asset',
  'time-series',
  'maintenance',
  'file-annotation',
  'model-3d',
  'files',
  'configured',
];

type ExportedFile = { externalId: string; dimension: string; runId: string; part: number; last: boolean };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** A listed file as the export wrote it, or null for any other (a part, a file of an older version, a stranger). */
function exportedFile(item: unknown): ExportedFile | null {
  if (!isRecord(item) || typeof item.externalId !== 'string' || !isRecord(item.metadata)) {
    return null;
  }
  const { dimension, runId, file, last } = item.metadata;
  const part = Number(file);
  if (typeof dimension !== 'string' || typeof runId !== 'string' || !Number.isInteger(part)) {
    return null;
  }
  return { externalId: item.externalId, dimension, runId, part, last: last === 'true' };
}

/**
 * Files holds what an export left: the files of each dimension from the run that last measured it. A run that was cut
 * short has files without the last one, so a dimension is read from its newest run that has it. Run ids sort by time.
 */
function groupFiles(files: ExportedFile[]): UnlinkedFileGroup[] {
  const complete = new Set(files.filter((entry) => entry.last).map((entry) => `${entry.dimension}\u0000${entry.runId}`));
  const newest = new Map<string, string>();
  for (const entry of files) {
    const current = newest.get(entry.dimension);
    if (complete.has(`${entry.dimension}\u0000${entry.runId}`) && (current === undefined || entry.runId > current)) {
      newest.set(entry.dimension, entry.runId);
    }
  }
  const rank = (dimension: string): number => {
    const index = DIMENSION_ORDER.indexOf(dimension);
    return index === -1 ? DIMENSION_ORDER.length : index;
  };
  return [...newest]
    .sort(([a], [b]) => rank(a) - rank(b) || a.localeCompare(b))
    .map(([dimension, runId]) => ({
      dimension,
      files: files
        .filter((entry) => entry.dimension === dimension && entry.runId === runId)
        .map((entry): UnlinkedFile => ({ externalId: entry.externalId, part: entry.part }))
        .sort((a, b) => a.part - b.part),
    }));
}

/**
 * Asks Files for the Excel files the export wrote and for download links to them. Reads only: a link is a signed URL
 * for a file that already exists, and nothing is created, changed or deleted.
 */
export class HttpExportService implements ExportService {
  private readonly deps: HttpExportServiceDeps;

  constructor(deps: HttpExportServiceDeps) {
    this.deps = deps;
  }

  async listUnlinkedFiles(): Promise<UnlinkedFileGroup[]> {
    const host = await resolveHost(this.deps.getHostApi);
    const exported: ExportedFile[] = [];
    let cursor: string | undefined;
    do {
      const body = await this.post(
        host,
        `${host.baseUrl}/api/v1/projects/${encodeURIComponent(host.project)}/files/list`,
        { filter: { externalIdPrefix: FILE_PREFIX }, limit: PAGE, ...(cursor === undefined ? {} : { cursor }) },
        'Listing the unlinked items files'
      );
      const items = isRecord(body) && Array.isArray(body.items) ? body.items : [];
      for (const item of items) {
        const entry = exportedFile(item);
        if (entry !== null) {
          exported.push(entry);
        }
      }
      cursor = isRecord(body) && typeof body.nextCursor === 'string' ? body.nextCursor : undefined;
    } while (cursor !== undefined);
    return groupFiles(exported);
  }

  async getDownloadUrl(externalId: string): Promise<string> {
    const host = await resolveHost(this.deps.getHostApi);
    const body = await this.post(
      host,
      `${host.baseUrl}/api/v1/projects/${encodeURIComponent(host.project)}/files/downloadlink`,
      { items: [{ externalId }] },
      'Requesting the download link'
    );
    const first = isRecord(body) && Array.isArray(body.items) ? body.items[0] : undefined;
    if (isRecord(first) && typeof first.downloadUrl === 'string') {
      return first.downloadUrl;
    }
    throw new BackendError('request-failed', `Requesting the download link failed: no link for ${externalId}`);
  }

  private async post(host: HostConnection, url: string, payload: unknown, action: string): Promise<unknown> {
    let response: Response;
    try {
      response = await fetchWithBackoff(this.deps.fetchFn, url, {
        method: 'POST',
        headers: { Authorization: `Bearer ${host.token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
    } catch (cause) {
      throw networkFailure(action, cause);
    }
    if (response.ok) {
      return response.json();
    }
    const text = await response.text();
    const message = apiMessage(text);
    const summary = `${action} failed (${response.status})${message === '' ? '' : `: ${message.slice(0, 300)}`}`;
    if (response.status === 401) {
      throw new BackendError('unauthenticated', summary, { status: response.status });
    }
    if (response.status === 403) {
      throw new BackendError('permission-denied', summary, { status: response.status, subject: 'files:read' });
    }
    throw new BackendError('request-failed', summary, { status: response.status });
  }
}
