import { createMockCogniteClient } from "@/test-utils/mockClient";
import { BLUEPRINT_REPORT_VIEW, BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { listReports } from "./blueprint-report.service";

vi.mock("@/utils/cdf/dms-concurrency", () => ({
  withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
}));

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

  beforeEach(() => {
    vi.clearAllMocks();
    client = createMockCogniteClient({ project: "test-project" } as never);
  });

  it("listReports reads every page by cursor without asking DMS to sort", async () => {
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
      .mockResolvedValueOnce(page(["r-3"]) as never);

    const rows = await listReports(client, "bp-1");

    expect(list).toHaveBeenCalledTimes(2);
    expect(list.mock.calls[0]?.[0]).not.toHaveProperty("sort");
    expect(list.mock.calls[1]?.[0]).toMatchObject({ cursor: "cursor-2" });
    expect(rows.map((r) => r.id).sort()).toEqual(["r-1", "r-2", "r-3"]);
  });

  it("listReports stops paging at the 5000 cap", async () => {
    const fullPage = (offset: number) => ({
      items: Array.from({ length: 1000 }, (_, i) => ({
        ...listInstanceItem(),
        externalId: `r-${offset + i}`,
      })),
      nextCursor: `after-${offset + 1000}`,
    });
    const list = vi.spyOn(client.instances, "list");
    for (let offset = 0; offset < 6000; offset += 1000) {
      list.mockResolvedValueOnce(fullPage(offset) as never);
    }

    const rows = await listReports(client);

    expect(list).toHaveBeenCalledTimes(5);
    expect(rows).toHaveLength(5000);
  });

  it("listReports sorts by createdTime, then uploadedTime, newest first, then externalId", async () => {
    const item = (externalId: string, createdTime: number | undefined, uploadedTime?: string) => {
      const base = listInstanceItem();
      base.properties.cdf_cdm["CogniteFile/v1"] = { name: externalId, uploadedTime } as never;
      const { createdTime: _ignored, ...rest } = base;
      return createdTime === undefined
        ? { ...rest, externalId }
        : { ...rest, externalId, createdTime };
    };
    vi.spyOn(client.instances, "list").mockResolvedValueOnce({
      items: [
        item("old", 1_000),
        item("tie-b", 2_000, "2025-01-01T00:00:00.000Z"),
        item("tie-later-upload", 2_000, "2025-06-01T00:00:00.000Z"),
        item("newest", 3_000),
        item("tie-a", 2_000, "2025-01-01T00:00:00.000Z"),
        item("no-created", undefined, "2030-01-01T00:00:00.000Z"),
      ],
    } as never);

    const rows = await listReports(client);

    expect(rows.map((r) => r.id)).toEqual([
      "newest",
      "tie-later-upload",
      "tie-a",
      "tie-b",
      "old",
      "no-created",
    ]);
  });
});
