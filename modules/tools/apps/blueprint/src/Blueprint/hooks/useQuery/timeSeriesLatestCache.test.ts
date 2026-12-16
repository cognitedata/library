import { createMockCogniteClient } from "@/test-utils/mockClient";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient } from "@tanstack/react-query";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  latestReadingQueryOptions,
  readLatestThroughCache,
  timeSeriesLatestQueryKey,
} from "./timeSeriesLatestCache";

const TS_VIEW = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" };

type Request = { instanceId?: { space: string; externalId: string } };

/** `retrieveLatest` answering node requests from `values` (keyed `space/externalId`). */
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

  it("reads the series asked for together in one request and fills one cache entry per series", async () => {
    answerByNode(sdk, { "sp/a": 5, "sp/b": "OPEN" });
    const readings = await readLatestThroughCache(
      queryClient,
      sdk,
      [
        { space: "sp", externalId: "a" },
        { space: "sp", externalId: "b" },
      ],
      TS_VIEW
    );
    expect(sdk.datapoints.retrieveLatest).toHaveBeenCalledTimes(1);
    expect(readings.get(instanceKey({ space: "sp", externalId: "a" }))?.value).toBe(5);
    expect(readings.get(instanceKey({ space: "sp", externalId: "b" }))?.value).toBe("OPEN");
    expect(
      queryClient.getQueryData(timeSeriesLatestQueryKey({ space: "sp", externalId: "a" }))
    ).toMatchObject({ value: 5 });
  });

  it("keeps the same externalId in two spaces apart", async () => {
    answerByNode(sdk, { "one/x": 1, "two/x": 2 });
    const readings = await readLatestThroughCache(
      queryClient,
      sdk,
      [
        { space: "one", externalId: "x" },
        { space: "two", externalId: "x" },
      ],
      TS_VIEW
    );
    expect(readings.get(instanceKey({ space: "one", externalId: "x" }))?.value).toBe(1);
    expect(readings.get(instanceKey({ space: "two", externalId: "x" }))?.value).toBe(2);
  });

  it("uses a fresh cache entry instead of reading again (the chip's value is the rule's value)", async () => {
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

  it("maps a series without a value to null, never 0, and leaves the others alone", async () => {
    answerByNode(sdk, { "sp/a": 3 });
    vi.spyOn(sdk.instances, "retrieve").mockResolvedValue({ items: [] } as never);
    const readings = await readLatestThroughCache(
      queryClient,
      sdk,
      [
        { space: "sp", externalId: "a" },
        { space: "sp", externalId: "missing" },
      ],
      TS_VIEW
    );
    expect(readings.get(instanceKey({ space: "sp", externalId: "a" }))?.value).toBe(3);
    expect(readings.get(instanceKey({ space: "sp", externalId: "missing" }))).toBeNull();
  });

  it("a failed read rejects the query and reports the series; the last good reading is given back", async () => {
    const a = { space: "sp", externalId: "a" };
    const err = Object.assign(new Error("boom"), { status: 400 });
    vi.mocked(sdk.datapoints.retrieveLatest).mockRejectedValue(err);
    const failures = { failedKeys: new Set<string>() };

    const none = await readLatestThroughCache(queryClient, sdk, [a], TS_VIEW, failures);
    expect(none.get(instanceKey(a))).toBeNull();
    expect([...failures.failedKeys]).toEqual([instanceKey(a)]);

    await expect(
      queryClient.fetchQuery(latestReadingQueryOptions(sdk, a, TS_VIEW))
    ).rejects.toThrow();

    queryClient.setQueryData(timeSeriesLatestQueryKey(a), {
      value: 9,
      timestamp: 1,
      isString: false,
    });
    queryClient.invalidateQueries({ queryKey: timeSeriesLatestQueryKey(a) });
    const again = { failedKeys: new Set<string>() };
    const last = await readLatestThroughCache(queryClient, sdk, [a], TS_VIEW, again);
    expect(last.get(instanceKey(a))?.value).toBe(9);
    expect(again.failedKeys.has(instanceKey(a))).toBe(true);
  });

  it("a series with no value is not a failure, and its missing classic id is looked up once", async () => {
    const a = { space: "sp", externalId: "a" };
    answerByNode(sdk, {});
    const retrieve = vi.spyOn(sdk.instances, "retrieve").mockResolvedValue({ items: [] } as never);
    const failures = { failedKeys: new Set<string>() };
    await readLatestThroughCache(queryClient, sdk, [a], TS_VIEW, failures);
    expect(failures.failedKeys.size).toBe(0);
    queryClient.removeQueries({ queryKey: timeSeriesLatestQueryKey(a) });
    await readLatestThroughCache(queryClient, sdk, [a], TS_VIEW, failures);
    expect(retrieve).toHaveBeenCalledTimes(1);
  });

  it("a failed classic-id lookup is a failure, not a missing id", async () => {
    const a = { space: "sp", externalId: "a" };
    answerByNode(sdk, {});
    vi.spyOn(sdk.instances, "retrieve").mockRejectedValue(
      Object.assign(new Error("boom"), { status: 400 })
    );
    const failures = { failedKeys: new Set<string>() };
    await readLatestThroughCache(queryClient, sdk, [a], TS_VIEW, failures);
    expect(failures.failedKeys.has(instanceKey(a))).toBe(true);
  });
});
