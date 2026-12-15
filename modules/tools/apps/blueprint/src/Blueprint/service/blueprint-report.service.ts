import { getLimits } from "@/app-config";
/**
 * Blueprint Report Service
 *
 * Handles persistence of saved blueprint analysis reports in CDF.
 * A report is a CogniteFile node (BlueprintReport view) whose content is the markdown.
 */

import { syncBlueprintReportTitleInMarkdown } from "@/Blueprint/reports/defaultBlueprintReportName";
import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import {
  BLUEPRINT_REPORT_VIEW,
  BLUEPRINT_SPACE,
  blueprintReportViewPropertyPath,
} from "@/utils/cdf/blueprint-views";
import {
  COGNITE_FILE_SOURCE,
  uploadCogniteFileContent,
  upsertCogniteFileNode,
} from "@/utils/cdf/cognite-file-node";
import { withDmsRetry } from "@/utils/cdf/dms-concurrency";
import { type CDFInstanceLike, extractInstanceProps } from "@/utils/cdf/index";
import { createLogger } from "@/utils/logger";
import { buildPdfBlobFromMarkdown } from "@/utils/markdownToPdf";
import type { CogniteClient } from "@cognite/sdk";
import { v4 as uuid } from "uuid";

const COGNITE_FILE_VIEW = COGNITE_FILE_SOURCE;
const REPORT_MIME_TYPE = "text/markdown";
const log = createLogger("reports");

/**
 * Save a new report: the CogniteFile node (with its BlueprintReport properties) first, then the
 * markdown as that node's content. No classic file is created; every app version since 1.1.0 reads
 * a report by instanceId first. A node whose upload fails is deleted again.
 */
export async function saveReport(
  client: CogniteClient,
  report: SavedBlueprintReport,
  userEmail: string
): Promise<SavedBlueprintReport> {
  const reportExternalId = `report-${uuid()}`;
  const node = { space: BLUEPRINT_SPACE, externalId: reportExternalId };
  const markdown = syncBlueprintReportTitleInMarkdown(report.markdown, report.name);

  await withDmsRetry("save blueprint report (upsert)", () =>
    upsertCogniteFileNode(
      client,
      node,
      { name: report.name, mimeType: REPORT_MIME_TYPE, sourceId: reportExternalId },
      {
        autoCreateDirectRelations: true,
        extraSources: [
          {
            source: {
              type: "view",
              space: BLUEPRINT_REPORT_VIEW.space,
              externalId: BLUEPRINT_REPORT_VIEW.externalId,
              version: BLUEPRINT_REPORT_VIEW.version,
            },
            properties: {
              blueprint: { space: BLUEPRINT_SPACE, externalId: report.blueprintExternalId },
              blueprintName: report.blueprintName,
              savedByEmail: userEmail,
              ...(report.comparisonMetrics !== undefined
                ? { comparisonMetrics: report.comparisonMetrics }
                : {}),
            },
          },
        ],
      }
    )
  );

  try {
    await uploadCogniteFileContent(client, node, markdown, REPORT_MIME_TYPE, (work) =>
      withDmsRetry("save blueprint report (upload link)", work)
    );
  } catch (error) {
    await deleteReportNode(client, reportExternalId).catch((cleanupError: unknown) =>
      log.warn("Could not remove a report whose content failed to upload", cleanupError)
    );
    throw error;
  }

  return {
    ...report,
    id: reportExternalId,
    markdown,
  };
}

/** Reports asked for per page (the DMS maximum). */
/** Stop paging after this many reports (and log): a guard against a runaway listing. */
const REPORTS_LIST_CAP = 5000;

type ReportInstance = CDFInstanceLike & { createdTime?: unknown; lastUpdatedTime?: unknown };

/**
 * List the saved reports, newest first, optionally scoped to a blueprint.
 *
 * No server-side sort: sorting on the node's `createdTime` is refused with a 400 on some projects
 * (atlas-demo), and `uploadedTime` is set only once content arrives. So every page is read (by
 * cursor, up to `REPORTS_LIST_CAP`) and the app sorts: node `createdTime`, then CogniteFile
 * `uploadedTime`, newest first, then `externalId`.
 */
export async function listReports(
  client: CogniteClient,
  blueprintExternalId?: string
): Promise<SavedBlueprintReport[]> {
  const filter = blueprintExternalId
    ? {
        nested: {
          scope: blueprintReportViewPropertyPath("blueprint"),
          filter: {
            and: [
              {
                equals: {
                  property: ["space"],
                  value: BLUEPRINT_SPACE,
                },
              },
              {
                equals: {
                  property: ["externalId"],
                  value: blueprintExternalId,
                },
              },
            ],
          },
        },
      }
    : { matchAll: {} };

  const items: ReportInstance[] = [];
  let cursor: string | undefined;
  do {
    const pageCursor = cursor;
    const page = await withDmsRetry("list blueprint reports", () =>
      client.instances.list({
        instanceType: "node",
        // Both sources required: BlueprintReport for our props, CogniteFile for name/uploadedTime
        sources: [
          {
            source: {
              type: "view",
              space: BLUEPRINT_REPORT_VIEW.space,
              externalId: BLUEPRINT_REPORT_VIEW.externalId,
              version: BLUEPRINT_REPORT_VIEW.version,
            },
          },
          {
            source: {
              type: "view",
              space: COGNITE_FILE_VIEW.space,
              externalId: COGNITE_FILE_VIEW.externalId,
              version: COGNITE_FILE_VIEW.version,
            },
          },
        ],
        filter,
        limit: getLimits().reportsPageSize,
        ...(pageCursor ? { cursor: pageCursor } : {}),
      })
    );
    items.push(...(page.items as ReportInstance[]));
    cursor = page.nextCursor ?? undefined;
    if (cursor && items.length >= REPORTS_LIST_CAP) {
      log.warn(`Stopped listing reports at ${items.length}; more are stored`, {
        blueprintExternalId,
      });
      break;
    }
  } while (cursor);

  return [...items].sort(compareReportInstancesNewestFirst).map(instanceToReport);
}

/** Newest first by node `createdTime`, then CogniteFile `uploadedTime`; `externalId` breaks ties. */
function compareReportInstancesNewestFirst(a: ReportInstance, b: ReportInstance): number {
  const byCreated = compareDescending(
    instanceCreatedOrUpdatedMs(a).created,
    instanceCreatedOrUpdatedMs(b).created
  );
  if (byCreated !== 0) return byCreated;
  const uploaded = (instance: ReportInstance) =>
    parseUploadedTimeMs(
      extractInstanceProps<{ uploadedTime?: unknown }>(instance, COGNITE_FILE_VIEW).uploadedTime
    );
  const byUploaded = compareDescending(uploaded(a), uploaded(b));
  if (byUploaded !== 0) return byUploaded;
  return a.externalId < b.externalId ? -1 : a.externalId > b.externalId ? 1 : 0;
}

/** Larger first; a missing value sorts after every present one. */
function compareDescending(a: number | undefined, b: number | undefined): number {
  if (a === b) return 0;
  if (a === undefined) return 1;
  if (b === undefined) return -1;
  return b - a;
}

function decodeDownloadBody(content: unknown): Promise<string> {
  if (typeof content === "string") {
    return Promise.resolve(content);
  }
  if (content instanceof ArrayBuffer) {
    return Promise.resolve(new TextDecoder("utf-8").decode(new Uint8Array(content)));
  }
  if (typeof Uint8Array !== "undefined" && content instanceof Uint8Array) {
    return Promise.resolve(new TextDecoder("utf-8").decode(content));
  }
  if (typeof Blob !== "undefined" && content instanceof Blob) {
    return content.text();
  }
  if (typeof Buffer !== "undefined" && Buffer.isBuffer(content)) {
    return Promise.resolve((content as Buffer).toString("utf-8"));
  }
  return Promise.resolve("");
}

/**
 * Get the markdown content of a report from the Files API.
 * Uses the SDK HTTP client for the binary GET (same pattern as blueprint shape-config hydration),
 * because bare `fetch(downloadUrl)` does not send CDF auth headers.
 */
export async function getReportMarkdown(
  client: CogniteClient,
  reportExternalId: string
): Promise<string> {
  let info: { downloadUrl?: string } | undefined;

  try {
    const byInstance = await client.files.getDownloadUrls([
      { instanceId: { space: BLUEPRINT_SPACE, externalId: reportExternalId } },
    ]);
    info = byInstance?.[0];
  } catch {
    info = undefined;
  }

  if (!info?.downloadUrl) {
    const urls = await client.files.getDownloadUrls([{ externalId: reportExternalId }]);
    info = urls?.[0];
  }

  if (!info?.downloadUrl) {
    throw new Error(`Failed to get download URL for report: ${reportExternalId}`);
  }
  const downloadUrl = info.downloadUrl;
  const fileContentResponse = await withDmsRetry("download blueprint report markdown", () =>
    client.get(downloadUrl)
  );
  return decodeDownloadBody(fileContentResponse.data);
}

function triggerFileDownload(blob: Blob, fileName: string): void {
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = fileName;
  a.style.display = "none";
  document.body.appendChild(a);
  a.click();
  a.remove();
  window.setTimeout(() => URL.revokeObjectURL(url), 60_000);
}

/**
 * Download a report as a PDF file.
 * Fetches markdown, converts to plain text (headings bold), and generates PDF via pdf-lib.
 */
export async function downloadReportAsPdf(
  client: CogniteClient,
  reportExternalId: string,
  reportName: string
): Promise<void> {
  const markdown = await getReportMarkdown(client, reportExternalId);
  const blob = await buildPdfBlobFromMarkdown(markdown, reportName);
  const fileName = `${reportName.replace(/[^a-z0-9_\-\s]/gi, "_")}.pdf`;
  triggerFileDownload(blob, fileName);
}

function deleteReportNode(client: CogniteClient, reportExternalId: string) {
  return withDmsRetry("delete blueprint report (DMS)", () =>
    client.instances.delete([
      { instanceType: "node", externalId: reportExternalId, space: BLUEPRINT_SPACE },
    ])
  );
}

/**
 * Delete a report: the node (with its content), then the classic file reports saved before 1.3.1
 * also have. Newer reports have none, so unknown ids are ignored.
 */
export async function deleteReport(client: CogniteClient, reportExternalId: string): Promise<void> {
  await deleteReportNode(client, reportExternalId);
  await client.post(`/api/v1/projects/${client.project}/files/delete`, {
    data: { items: [{ externalId: reportExternalId }], ignoreUnknownIds: true },
  });
}

/** DMS often returns scalars as `[value, metadata?]`; unwrap the written value. */
function dmsScalar(value: unknown): unknown {
  if (Array.isArray(value) && value.length > 0) {
    return value[0];
  }
  return value;
}

/** Parse CogniteFile `uploadedTime` (ISO string, epoch ms, or DMS tuple) to epoch ms. */
function parseUploadedTimeMs(value: unknown): number | undefined {
  const v = dmsScalar(value);
  if (v == null || v === "") return undefined;
  if (typeof v === "number" && Number.isFinite(v)) {
    return v;
  }
  if (typeof v === "string") {
    const t = Date.parse(v);
    return Number.isFinite(t) ? t : undefined;
  }
  return undefined;
}

function instanceCreatedOrUpdatedMs(instance: {
  createdTime?: unknown;
  lastUpdatedTime?: unknown;
}): {
  created?: number;
  updated?: number;
} {
  const created =
    typeof instance.createdTime === "number" && Number.isFinite(instance.createdTime)
      ? instance.createdTime
      : undefined;
  const updated =
    typeof instance.lastUpdatedTime === "number" && Number.isFinite(instance.lastUpdatedTime)
      ? instance.lastUpdatedTime
      : undefined;
  return { created, updated };
}

/**
 * Convert a DMS instance to SavedBlueprintReport.
 *
 * DMS returns properties nested as: properties[space][externalId/version][propertyName]
 * We use extractInstanceProps() which handles all format variants automatically.
 *
 * `savedAt` prefers CogniteFile.uploadedTime, then node createdTime / lastUpdatedTime.
 * Avoid `new Date()` as fallback when listing — that made every row show the same "saved" time.
 */
function instanceToReport(instance: ReportInstance): SavedBlueprintReport {
  const reportProps = extractInstanceProps<{
    blueprintName?: string;
    savedByEmail?: string;
    blueprint?: { space: string; externalId: string };
    comparisonMetrics?: unknown;
  }>(instance, BLUEPRINT_REPORT_VIEW);

  const fileProps = extractInstanceProps<{
    name?: unknown;
    uploadedTime?: unknown;
  }>(instance, COGNITE_FILE_VIEW);

  const uploadedMs = parseUploadedTimeMs(fileProps.uploadedTime);
  const { created, updated } = instanceCreatedOrUpdatedMs(instance);
  const savedMs = uploadedMs ?? created ?? updated ?? Date.now();

  const displayNameRaw = dmsScalar(fileProps.name);
  const displayName =
    displayNameRaw != null && displayNameRaw !== "" ? String(displayNameRaw) : undefined;

  return {
    id: instance.externalId,
    name: displayName ?? reportProps.blueprintName ?? "Untitled Report",
    markdown: "", // Loaded on-demand via getReportMarkdown
    blueprintExternalId: reportProps.blueprint?.externalId ?? "",
    blueprintName: String(dmsScalar(reportProps.blueprintName) ?? ""),
    savedByEmail: String(dmsScalar(reportProps.savedByEmail) ?? "unknown"),
    savedAt: new Date(savedMs).toISOString(),
    comparisonMetrics: reportProps.comparisonMetrics as SavedBlueprintReport["comparisonMetrics"],
  };
}
