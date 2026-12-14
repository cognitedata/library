import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { BLUEPRINT_REPORT_VIEW, BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  deleteReport,
  getReportMarkdown,
  listReports,
  saveReport,
} from "./blueprint-report.service";

// Collaborator is a static import with no injection seam; bypasses retry wrappers in unit tests.
vi.mock("@/utils/cdf/dms-concurrency", () => ({
  withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
}));

// Pins generated IDs so assertions are deterministic.
vi.mock("uuid", () => ({
  v4: () => "uuid-1",
}));

// Collaborator is a static import with no injection seam; stubbed to isolate report serialization.
vi.mock("@/Blueprint/reports/defaultBlueprintReportName", () => ({
  syncBlueprintReportTitleInMarkdown: (markdown: string, name: string) => markdown || `# ${name}`,
}));

function baseReport(overrides: Partial<SavedBlueprintReport> = {}): SavedBlueprintReport {
  return {
    id: "pending",
    name: "Unit Report",
    markdown: "# Unit Report\n\nBody",
    blueprintExternalId: "bp-1",
    blueprintName: "Bridge Unit",
    savedAt: "2025-06-15T12:00:00.000Z",
    savedByEmail: "alice@test.com",
    ...overrides,
  };
}

function listInstanceItem() {
  const reportViewKey = `${BLUEPRINT_REPORT_VIEW.externalId}/${BLUEPRINT_REPORT_VIEW.version}`;
  return {
    externalId: "report-uuid-1",
    createdTime: 1_700_000_000_000,
    lastUpdatedTime: 1_700_000_100_000,
    properties: {
      [BLUEPRINT_SPACE]: {
        [reportViewKey]: {
          blueprintName: "Bridge Unit",
          savedByEmail: "alice@test.com",
          blueprint: { space: BLUEPRINT_SPACE, externalId: "bp-1" },
        },
      },
      cdf_cdm: {
        "CogniteFile/v1": {
          name: "Unit Report",
          uploadedTime: "2025-06-15T12:00:00.000Z",
        },
      },
    },
  };
}

describe("blueprint-report.service", () => {
  let client: CogniteClient;

  let post: ReturnType<typeof vi.fn>;
  let put: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    vi.clearAllMocks();
    vi.unstubAllGlobals();
    post = vi.fn(async (url: string) =>
      url.endsWith("/files/uploadlink")
        ? { data: { items: [{ uploadUrl: "https://upload/report" }] } }
        : { data: {} }
    );
    client = createMockCogniteClient({ project: "test-project", post } as never);
    put = vi.fn(async () => ({ ok: true, status: 200 }));
    vi.stubGlobal("fetch", put);
  });

  function reportUpsert() {
    return vi.mocked(client.instances.upsert).mock.calls[0]?.[0] as {
      items: Array<{
        space: string;
        externalId: string;
        sources: Array<{ source: { space: string; externalId: string }; properties: object }>;
      }>;
    };
  }

  it("saveReport writes the node, then the markdown as its content, and no classic file", async () => {
    const saved = await saveReport(client, baseReport(), "alice@test.com");

    expect(client.files.upload).not.toHaveBeenCalled();
    const call = reportUpsert();
    expect(call.items[0]).toMatchObject({ space: BLUEPRINT_SPACE, externalId: "report-uuid-1" });
    const fileSource = call.items[0]?.sources.find((entry) => entry.source.space === "cdf_cdm");
    expect(fileSource?.properties).toEqual({
      name: "Unit Report",
      mimeType: "text/markdown",
      sourceId: "report-uuid-1",
    });
    expect(post).toHaveBeenCalledWith("/api/v1/projects/test-project/files/uploadlink", {
      data: {
        items: [{ instanceId: { space: BLUEPRINT_SPACE, externalId: "report-uuid-1" } }],
      },
    });
    expect(put).toHaveBeenCalledWith(
      "https://upload/report",
      expect.objectContaining({ method: "PUT", headers: { "Content-Type": "text/markdown" } })
    );
    const body = put.mock.calls[0]?.[1]?.body as Blob;
    expect(await body.text()).toBe("# Unit Report\n\nBody");
    // Node before content.
    expect(vi.mocked(client.instances.upsert).mock.invocationCallOrder[0]).toBeLessThan(
      post.mock.invocationCallOrder[0] ?? 0
    );
    expect(saved).toMatchObject({
      id: "report-uuid-1",
      name: "Unit Report",
      blueprintExternalId: "bp-1",
    });
  });

  it("saveReport never writes system-managed CogniteFile properties", async () => {
    await saveReport(client, baseReport(), "alice@test.com");
    for (const entry of reportUpsert().items[0]?.sources ?? []) {
      for (const key of ["isUploaded", "uploadedTime", "path", "root", "pathLastUpdatedTime"]) {
        expect(entry.properties).not.toHaveProperty(key);
      }
    }
  });

  it("saveReport deletes the node again when the content upload fails", async () => {
    put.mockResolvedValue({ ok: false, status: 500 });

    await expect(saveReport(client, baseReport(), "alice@test.com")).rejects.toThrow(
      "File upload failed: 500"
    );
    expect(client.instances.delete).toHaveBeenCalledWith([
      { instanceType: "node", externalId: "report-uuid-1", space: BLUEPRINT_SPACE },
    ]);
  });

  it("listReports asks DMS for no sort (a createdTime sort is a 400 on some projects)", async () => {
    await listReports(client);
    const request = vi.mocked(client.instances.list).mock.calls[0]?.[0] as Record<string, unknown>;
    expect(request).not.toHaveProperty("sort");
    expect(request).not.toHaveProperty("cursor");
    expect(request.limit).toBe(1000);
  });

  it("listReports reads every page by cursor and concatenates them", async () => {
    const page = (ids: string[], nextCursor?: string) => ({
      items: ids.map((externalId, i) => ({
        ...listInstanceItem(),
        externalId,
        createdTime: 1_700_000_000_000 - i,
      })),
      nextCursor,
    });
    const list = vi
      .spyOn(client.instances, "list")
      .mockResolvedValueOnce(page(["r-1", "r-2"], "cursor-2") as never)
      .mockResolvedValueOnce(page(["r-3"], "cursor-3") as never)
      .mockResolvedValueOnce(page(["r-4"]) as never);

    const rows = await listReports(client, "bp-1");

    expect(list).toHaveBeenCalledTimes(3);
    expect(list.mock.calls[1]?.[0]).toMatchObject({ cursor: "cursor-2" });
    expect(list.mock.calls[2]?.[0]).toMatchObject({ cursor: "cursor-3" });
    for (const [request] of list.mock.calls) {
      expect(request).not.toHaveProperty("sort");
      expect(request).toMatchObject({
        filter: expect.objectContaining({ nested: expect.anything() }),
      });
    }
    expect(rows.map((r) => r.id).sort()).toEqual(["r-1", "r-2", "r-3", "r-4"]);
  });

  it("listReports stops paging at the cap", async () => {
    const fullPage = (offset: number) => ({
      items: Array.from({ length: 1000 }, (_, i) => ({
        ...listInstanceItem(),
        externalId: `r-${offset + i}`,
      })),
      nextCursor: `after-${offset + 1000}`,
    });
    const list = vi.spyOn(client.instances, "list");
    for (let offset = 0; offset < 10_000; offset += 1000) {
      list.mockResolvedValueOnce(fullPage(offset) as never);
    }

    const rows = await listReports(client);

    expect(list).toHaveBeenCalledTimes(5);
    expect(rows).toHaveLength(5000);
  });

  it("listReports sorts in the app: node createdTime, then uploadedTime, newest first, then externalId", async () => {
    const item = (externalId: string, createdTime: number | undefined, uploadedTime?: string) => {
      const base = listInstanceItem();
      base.properties.cdf_cdm["CogniteFile/v1"] = { name: externalId, uploadedTime } as never;
      const { createdTime: _ignored, ...rest } = base;
      return createdTime === undefined
        ? { ...rest, externalId }
        : { ...rest, externalId, createdTime };
    };
    vi.spyOn(client.instances, "list")
      .mockResolvedValueOnce({
        items: [
          item("old", 1_000),
          item("tie-b", 2_000, "2025-01-01T00:00:00.000Z"),
          item("no-created", undefined, "2030-01-01T00:00:00.000Z"),
        ],
        nextCursor: "next",
      } as never)
      .mockResolvedValueOnce({
        items: [
          item("tie-later-upload", 2_000, "2025-06-01T00:00:00.000Z"),
          item("newest", 3_000),
          item("tie-a", 2_000, "2025-01-01T00:00:00.000Z"),
          item("tie-no-upload", 2_000),
        ],
      } as never);

    const rows = await listReports(client);

    expect(rows.map((r) => r.id)).toEqual([
      "newest",
      "tie-later-upload",
      "tie-a",
      "tie-b",
      "tie-no-upload",
      "old",
      "no-created",
    ]);
  });

  it("listReports passes a DMS 400 on (the list shows it with Retry)", async () => {
    vi.spyOn(client.instances, "list").mockRejectedValue(
      Object.assign(new Error("Request failed"), { status: 400 })
    );
    await expect(listReports(client)).rejects.toMatchObject({ status: 400 });
  });

  it("getReportMarkdown opens a new report by its instanceId", async () => {
    const get = vi.fn().mockResolvedValue({ data: "# New report" });
    const withGet = createMockCogniteClient({ project: "test-project", get } as never);
    vi.mocked(withGet.files.getDownloadUrls).mockResolvedValueOnce([
      { downloadUrl: "https://download/new.md" },
    ] as never);

    await expect(getReportMarkdown(withGet, "report-uuid-1")).resolves.toBe("# New report");
    expect(withGet.files.getDownloadUrls).toHaveBeenCalledTimes(1);
    expect(withGet.files.getDownloadUrls).toHaveBeenCalledWith([
      { instanceId: { space: BLUEPRINT_SPACE, externalId: "report-uuid-1" } },
    ]);
  });

  it("listReports maps DMS instances to SavedBlueprintReport rows", async () => {
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [listInstanceItem()],
    } as never);

    const rows = await listReports(client, "bp-1");

    expect(client.instances.list).toHaveBeenCalledWith(
      expect.objectContaining({
        instanceType: "node",
        limit: 1000,
      })
    );
    expect(client.instances.list).toHaveBeenCalledTimes(1);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      id: "report-uuid-1",
      name: "Unit Report",
      blueprintExternalId: "bp-1",
      blueprintName: "Bridge Unit",
      savedByEmail: "alice@test.com",
    });
  });

  it("saveReport propagates DMS upsert errors", async () => {
    vi.spyOn(client.instances, "upsert").mockRejectedValue(new Error("DMS unavailable"));

    await expect(saveReport(client, baseReport(), "alice@test.com")).rejects.toThrow(
      "DMS unavailable"
    );
  });

  it("getReportMarkdown throws when no download URL is returned", async () => {
    vi.spyOn(client.files, "getDownloadUrls").mockResolvedValue([] as never);

    await expect(getReportMarkdown(client, "report-missing")).rejects.toThrow(
      "Failed to get download URL for report: report-missing"
    );
  });

  it("deleteReport removes the node, then any classic file of an older report", async () => {
    await deleteReport(client, "report-uuid-1");

    expect(client.instances.delete).toHaveBeenCalledWith([
      {
        instanceType: "node",
        externalId: "report-uuid-1",
        space: BLUEPRINT_SPACE,
      },
    ]);
    expect(post).toHaveBeenCalledWith("/api/v1/projects/test-project/files/delete", {
      data: { items: [{ externalId: "report-uuid-1" }], ignoreUnknownIds: true },
    });
  });

  it("saveReport includes comparisonMetrics when provided", async () => {
    const upsert = vi.spyOn(client.instances, "upsert").mockResolvedValue({ items: [] } as never);

    await saveReport(
      client,
      baseReport({ comparisonMetrics: { delta: 3 } as never }),
      "alice@test.com"
    );

    const upsertCall = upsert.mock.calls[0]?.[0] as {
      items: Array<{ sources: Array<{ properties: Record<string, unknown> }> }>;
    };
    const reportSource = upsertCall.items[0]?.sources[1];
    expect(reportSource?.properties).toEqual(
      expect.objectContaining({ comparisonMetrics: { delta: 3 } })
    );
  });

  it("listReports without blueprint filter uses matchAll", async () => {
    const list = vi.spyOn(client.instances, "list").mockResolvedValue({ items: [] } as never);
    await listReports(client);
    expect(list).toHaveBeenCalledWith(expect.objectContaining({ filter: { matchAll: {} } }));
  });

  it("listReports maps DMS tuple scalars and numeric uploadedTime", async () => {
    const reportViewKey = `${BLUEPRINT_REPORT_VIEW.externalId}/${BLUEPRINT_REPORT_VIEW.version}`;
    vi.spyOn(client.instances, "list").mockResolvedValue({
      items: [
        {
          externalId: "report-tuple",
          createdTime: 1_700_000_000_000,
          properties: {
            [BLUEPRINT_SPACE]: {
              [reportViewKey]: {
                blueprintName: ["Tuple Name"],
                savedByEmail: ["bob@test.com"],
                blueprint: { space: BLUEPRINT_SPACE, externalId: "bp-2" },
              },
            },
            cdf_cdm: {
              "CogniteFile/v1": {
                name: ["Tuple Report"],
                uploadedTime: 1_700_000_050_000,
              },
            },
          },
        },
      ],
    } as never);

    const rows = await listReports(client);
    expect(rows[0]).toMatchObject({
      id: "report-tuple",
      name: "Tuple Report",
      blueprintExternalId: "bp-2",
      savedByEmail: "bob@test.com",
    });
  });

  it("getReportMarkdown fetches content via SDK get with string body", async () => {
    vi.spyOn(client.files, "getDownloadUrls")
      .mockResolvedValueOnce([] as never)
      .mockResolvedValueOnce([{ downloadUrl: "https://download/report.md" }] as never);
    const clientWithGet = createMockCogniteClient({
      project: "test-project",
      get: vi.fn().mockResolvedValue({ data: "# Report body" }),
    });
    Object.assign(clientWithGet, {
      files: client.files,
      instances: client.instances,
    });

    await expect(getReportMarkdown(clientWithGet, "report-uuid-1")).resolves.toBe("# Report body");
  });

  it("getReportMarkdown decodes ArrayBuffer download bodies", async () => {
    const clientWithGet = createMockCogniteClient({
      project: "test-project",
      get: vi.fn().mockResolvedValue({ data: new TextEncoder().encode("buffer body").buffer }),
    });
    vi.spyOn(clientWithGet.files, "getDownloadUrls").mockResolvedValue([
      { downloadUrl: "https://download/report.md" },
    ] as never);

    await expect(getReportMarkdown(clientWithGet, "report-uuid-1")).resolves.toBe("buffer body");
  });

  it("downloadReportAsPdf builds pdf and triggers download", async () => {
    const clientWithGet = createMockCogniteClient({
      project: "test-project",
      get: vi.fn().mockResolvedValue({ data: "# Title\n\nBody" }),
    });
    vi.spyOn(clientWithGet.files, "getDownloadUrls").mockResolvedValue([
      { downloadUrl: "https://download/report.md" },
    ] as never);
    const click = vi.fn();
    const anchor = {
      href: "",
      download: "",
      style: { display: "" },
      click,
      remove: vi.fn(),
    } as unknown as HTMLAnchorElement;
    vi.spyOn(document, "createElement").mockReturnValue(anchor);
    vi.spyOn(document.body, "appendChild").mockImplementation(() => anchor);
    vi.spyOn(document.body, "removeChild").mockImplementation(() => anchor);
    vi.spyOn(URL, "createObjectURL").mockReturnValue("blob:pdf");
    vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => {});

    const { downloadReportAsPdf } = await import("./blueprint-report.service");
    await downloadReportAsPdf(clientWithGet, "report-uuid-1", "My Report!");

    expect(click).toHaveBeenCalled();
    expect(anchor.download).toBe("My Report_.pdf");
  });

  it("maps report with numeric uploadedTime and missing display name", async () => {
    const item = listInstanceItem();
    item.properties.cdf_cdm["CogniteFile/v1"] = {
      name: "",
      uploadedTime: 1_700_000_500_000,
    } as never;
    // biome-ignore lint/performance/noDelete: the test covers a missing key, not an undefined value
    delete (
      item.properties[BLUEPRINT_SPACE][
        `${BLUEPRINT_REPORT_VIEW.externalId}/${BLUEPRINT_REPORT_VIEW.version}`
      ] as { blueprintName?: string }
    ).blueprintName;

    vi.spyOn(client.instances, "list").mockResolvedValue({ items: [item] } as never);
    const reports = await listReports(client);
    expect(reports[0]?.name).toBe("Untitled Report");
    expect(reports[0]?.savedAt).toBeDefined();
  });

  it("uses createdTime when uploadedTime is absent", async () => {
    const item = listInstanceItem();
    item.properties.cdf_cdm["CogniteFile/v1"] = { name: "Timed report" } as never;
    item.createdTime = 1_600_000_000_000;
    item.lastUpdatedTime = 1_600_000_100_000;

    vi.spyOn(client.instances, "list").mockResolvedValue({ items: [item] } as never);
    const reports = await listReports(client);
    expect(reports[0]?.name).toBe("Timed report");
    expect(new Date(reports[0]!.savedAt).getTime()).toBe(1_600_000_000_000);
  });

  it("parses DMS tuple scalar values in list results", async () => {
    const item = listInstanceItem();
    item.properties.cdf_cdm["CogniteFile/v1"] = {
      name: ["Tuple name", { type: "string" }],
      uploadedTime: ["2025-07-01T00:00:00.000Z", { type: "string" }],
    } as never;

    vi.spyOn(client.instances, "list").mockResolvedValue({ items: [item] } as never);
    const reports = await listReports(client);
    expect(reports[0]?.name).toBe("Tuple name");
  });

  it("falls back to createdTime when uploadedTime is invalid", async () => {
    const item = listInstanceItem();
    item.properties.cdf_cdm["CogniteFile/v1"] = {
      name: "Invalid time report",
      uploadedTime: "not-a-valid-date",
    } as never;
    item.createdTime = 1_600_000_222_000;

    vi.spyOn(client.instances, "list").mockResolvedValue({ items: [item] } as never);
    const reports = await listReports(client);
    expect(reports[0]?.name).toBe("Invalid time report");
    expect(new Date(reports[0]!.savedAt).getTime()).toBe(1_600_000_222_000);
  });

  it("uses lastUpdatedTime when createdTime is missing", async () => {
    const item = listInstanceItem();
    item.properties.cdf_cdm["CogniteFile/v1"] = { name: "Updated only" } as never;
    // biome-ignore lint/performance/noDelete: the test covers a missing key, not an undefined value
    delete (item as { createdTime?: number }).createdTime;
    item.lastUpdatedTime = 1_600_000_333_000;

    vi.spyOn(client.instances, "list").mockResolvedValue({ items: [item] } as never);
    const reports = await listReports(client);
    expect(new Date(reports[0]!.savedAt).getTime()).toBe(1_600_000_333_000);
  });
});
