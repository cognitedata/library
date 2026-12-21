import { createMockCogniteClient } from "@/test-utils/mockClient";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient } from "@tanstack/react-query";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { readLatestThroughCache, timeSeriesLatestQueryKey } from "./timeSeriesLatestCache";

const TS_VIEW = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" };
type Request = { instanceId?: { space: string; externalId: string } };

function answerByNode(sdk: CogniteClient, values: Record<string, number | string>) {
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: Request[]) =>
    items.flatMap((item) => {
      if (!item.instanceId) return [];
      const value = values[`${item.instanceId.space}/${item.instanceId.externalId}`];
      return value === undefined
        ? []
        : [
            {
              id: 1,
              instanceId: item.instanceId,
              isString: typeof value === "string",
              datapoints: [{ timestamp: new Date(1_000), value }],
            },
          ];
    })) as never);
}

describe("readLatestThroughCache", () => {
  let sdk: CogniteClient;
  let queryClient: QueryClient;

  beforeEach(() => {
    sdk = createMockCogniteClient() as unknown as CogniteClient;
    queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  });

  it("batches requests, populates cache per series, and keeps spaces distinct", async () => {
    answerByNode(sdk, { "one/x": 1, "two/x": "OPEN" });
    const readings = await readLatestThroughCache(
      queryClient,
      sdk,
      [
        { space: "one", externalId: "x" },
        { space: "two", externalId: "x" },
      ],
      TS_VIEW
    );
    expect(sdk.datapoints.retrieveLatest).toHaveBeenCalledTimes(1);
    expect(readings.get(instanceKey({ space: "one", externalId: "x" }))?.value).toBe(1);
    expect(readings.get(instanceKey({ space: "two", externalId: "x" }))?.value).toBe("OPEN");
    expect(
      queryClient.getQueryData(timeSeriesLatestQueryKey({ space: "one", externalId: "x" }))
    ).toMatchObject({
      value: 1,
    });
  });

  it("uses a fresh cache entry without re-fetching", async () => {
    queryClient.setQueryData(timeSeriesLatestQueryKey({ space: "sp", externalId: "a" }), {
      value: 7,
      timestamp: 1,
      isString: false,
    });
    const readings = await readLatestThroughCache(
      queryClient,
      sdk,
      [{ space: "sp", externalId: "a" }],
      TS_VIEW
    );
    expect(readings.get(instanceKey({ space: "sp", externalId: "a" }))?.value).toBe(7);
    expect(sdk.datapoints.retrieveLatest).not.toHaveBeenCalled();
  });
});
