import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { instanceKey } from "./read-values";
import { readLatestDatapoints } from "./time-series-latest";

const key = (space: string, externalId: string) => instanceKey({ space, externalId });

const NOW = Date.UTC(2026, 5, 1, 12, 0, 0);

type Request = {
  instanceId?: { space: string; externalId: string };
  id?: number;
  externalId?: string;
  before?: number;
};

const series = (key: { id?: number; externalId?: string }, timestamp: number, value: unknown) => ({
  id: key.id ?? 0,
  ...(key.externalId !== undefined && { externalId: key.externalId }),
  isString: typeof value === "string",
  datapoints: [{ timestamp: new Date(timestamp), value }],
});

/**
 * `retrieveLatest`: node requests get nothing (so every series falls back to its classic id); classic
 * requests are answered by `answer`, in request order, leaving out what it returns undefined for.
 */
function mockClassicOnly(
  sdk: CogniteClient,
  answer: (request: Request) => ReturnType<typeof series> | undefined
) {
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: Request[]) =>
    items.flatMap((item) => {
      if (item.instanceId) return [];
      const result = answer(item);
      return result ? [result] : [];
    })) as never);
}

beforeEach(() => {
  vi.spyOn(Date, "now").mockReturnValue(NOW);
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe("readLatestDatapoints", () => {
  it("sends each ref's own `before`, and now for refs without one", async () => {
    const sdk = createMockCogniteClient();

    await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "a", before: NOW - 5_000 },
      { space: "sp", externalId: "b" },
      { space: "other", externalId: "a", before: NOW - 9_000 },
    ]);

    expect(sdk.datapoints.retrieveLatest).toHaveBeenCalledTimes(1);
    expect(vi.mocked(sdk.datapoints.retrieveLatest).mock.calls[0]).toEqual([
      [
        { instanceId: { space: "sp", externalId: "a" }, before: NOW - 5_000 },
        { instanceId: { space: "sp", externalId: "b" }, before: NOW },
        { instanceId: { space: "other", externalId: "a" }, before: NOW - 9_000 },
      ],
      { ignoreUnknownIds: true },
    ]);
  });

  it("assigns classic-id results to the right series when one id is asked for with different `before`s", async () => {
    const sdk = createMockCogniteClient();
    // Every request for id 7 is answered with the reading just before its own `before`.
    mockClassicOnly(sdk, (request) =>
      request.id === 7 ? series({ id: 7 }, (request.before ?? 0) - 1, request.before) : undefined
    );

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "early", id: 7, before: NOW - 60_000 },
      { space: "sp", externalId: "late", id: 7, before: NOW - 1_000 },
      // Same id and same `before` as "early": one request, both get its answer.
      { space: "sp2", externalId: "early-copy", id: 7, before: NOW - 60_000 },
    ]);

    const classicCall = vi.mocked(sdk.datapoints.retrieveLatest).mock.calls[1]?.[0];
    expect(classicCall).toEqual([
      { id: 7, before: NOW - 60_000 },
      { id: 7, before: NOW - 1_000 },
    ]);
    expect(out.get(key("sp", "early"))).toMatchObject({
      timestamp: NOW - 60_001,
      value: NOW - 60_000,
    });
    expect(out.get(key("sp", "late"))).toMatchObject({
      timestamp: NOW - 1_001,
      value: NOW - 1_000,
    });
    expect(out.get(key("sp2", "early-copy"))).toMatchObject({ timestamp: NOW - 60_001 });
  });

  it("keeps classic-id results in place when an unknown id is left out of the response", async () => {
    const sdk = createMockCogniteClient();
    mockClassicOnly(sdk, (request) => {
      if (request.id === 6) return undefined; // unknown: ignoreUnknownIds leaves it out
      if (request.id !== undefined)
        return series({ id: request.id }, NOW - request.id, request.id * 10);
      return series({ externalId: request.externalId }, NOW - 100, `text:${request.externalId}`);
    });

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "five", id: 5 },
      { space: "sp", externalId: "six", id: 6 },
      { space: "sp", externalId: "seven", id: 7 },
      // A numeric legacy externalId is a classic id; any other is a classic externalId.
      { space: "sp", externalId: "eight", legacyExternalId: "8" },
      { space: "sp", externalId: "named", legacyExternalId: "old-name" },
    ]);

    expect(vi.mocked(sdk.datapoints.retrieveLatest).mock.calls[1]?.[0]).toEqual([
      { id: 5, before: NOW },
      { id: 6, before: NOW },
      { id: 7, before: NOW },
      { id: 8, before: NOW },
      { externalId: "old-name", before: NOW },
    ]);
    expect(out.get(key("sp", "five"))).toMatchObject({ value: 50, timestamp: NOW - 5 });
    expect(out.get(key("sp", "six"))).toBeNull();
    expect(out.get(key("sp", "seven"))).toMatchObject({ value: 70, timestamp: NOW - 7 });
    expect(out.get(key("sp", "eight"))).toMatchObject({ value: 80, timestamp: NOW - 8 });
    expect(out.get(key("sp", "named"))).toMatchObject({ value: "text:old-name", isString: true });
  });

  it("prefers the node's own reading and never asks the classic id for it", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: Request[]) =>
      items.flatMap((item) =>
        item.instanceId?.externalId === "has-data"
          ? [{ ...series({ id: 1 }, NOW - 10, 3), instanceId: item.instanceId }]
          : []
      )) as never);

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "has-data", id: 1 },
      { space: "sp", externalId: "no-data", id: 2 },
    ]);

    expect(vi.mocked(sdk.datapoints.retrieveLatest).mock.calls[1]?.[0]).toEqual([
      { id: 2, before: NOW },
    ]);
    expect(out.get(key("sp", "has-data"))).toMatchObject({ value: 3, timestamp: NOW - 10 });
    expect(out.get(key("sp", "no-data"))).toBeNull();
  });
});

/** `retrieveLatest` answering every node request with `answer(externalId, index)` (undefined = left out). */
function mockByNode(sdk: CogniteClient, answer: (externalId: string, index: number) => unknown) {
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: Request[]) =>
    items.flatMap((item, index) => {
      if (!item.instanceId) return [];
      const result = answer(item.instanceId.externalId, index);
      return result ? [{ ...(result as object), instanceId: item.instanceId }] : [];
    })) as never);
}

// What the removed `fetchMultipleTimeSeriesLatest` guaranteed and the shared reader still must.
describe("readLatestDatapoints (carried over from the old batch reader)", () => {
  it("asks for nothing when there is nothing to read", async () => {
    const sdk = createMockCogniteClient();
    const out = await readLatestDatapoints(sdk, []);
    expect(out.size).toBe(0);
    expect(sdk.datapoints.retrieveLatest).not.toHaveBeenCalled();
  });

  it("keeps text values as text and numbers as numbers", async () => {
    const sdk = createMockCogniteClient();
    mockByNode(sdk, (externalId) =>
      externalId === "a"
        ? { isString: false, datapoints: [{ timestamp: 1, value: 1 }] }
        : { isString: true, datapoints: [{ timestamp: 2, value: "on" }] }
    );

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "a" },
      { space: "sp", externalId: "b" },
    ]);

    expect(out.get(key("sp", "a"))).toMatchObject({ value: 1, isString: false });
    expect(out.get(key("sp", "b"))).toMatchObject({ value: "on", isString: true });
  });

  it("carries unit and unitExternalId, and leaves them out when absent or not text", async () => {
    const sdk = createMockCogniteClient();
    mockByNode(sdk, (externalId) => {
      const point = { datapoints: [{ timestamp: 1, value: 1 }], isString: false };
      if (externalId === "a") return { ...point, unit: "psi", unitExternalId: "pressure:psi" };
      if (externalId === "b") return { ...point, unit: { x: 1 }, unitExternalId: " " };
      return point;
    });

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "a" },
      { space: "sp", externalId: "b" },
      { space: "sp", externalId: "c" },
    ]);

    expect(out.get(key("sp", "a"))).toMatchObject({ unit: "psi", unitExternalId: "pressure:psi" });
    expect(out.get(key("sp", "b"))).not.toHaveProperty("unit");
    expect(out.get(key("sp", "b"))).not.toHaveProperty("unitExternalId");
    expect(out.get(key("sp", "c"))).not.toHaveProperty("unit");
  });

  it("parses string timestamps and maps a series without datapoints to null, never 0", async () => {
    const sdk = createMockCogniteClient();
    mockByNode(sdk, (externalId) =>
      externalId === "a"
        ? { isString: false, datapoints: [{ timestamp: "2024-01-01T00:00:00.000Z", value: 1 }] }
        : { isString: false, datapoints: [] }
    );

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "a" },
      { space: "sp", externalId: "b" },
    ]);

    expect(out.get(key("sp", "a"))?.timestamp).toBe(new Date("2024-01-01T00:00:00.000Z").getTime());
    expect(out.get(key("sp", "b"))).toBeNull();
    // No classic id to fall back to: one request only.
    expect(sdk.datapoints.retrieveLatest).toHaveBeenCalledTimes(1);
  });

  it("splits a long list into requests of at most 100 series", async () => {
    const sdk = createMockCogniteClient();
    mockByNode(sdk, (_externalId, index) => ({
      isString: false,
      datapoints: [{ timestamp: 1, value: index }],
    }));
    const many = Array.from({ length: 250 }, (_, i) => ({ space: "sp", externalId: `ts-${i}` }));

    const out = await readLatestDatapoints(sdk, many);

    expect(
      vi.mocked(sdk.datapoints.retrieveLatest).mock.calls.map((call) => call[0].length)
    ).toEqual([100, 100, 50]);
    expect(out.size).toBe(250);
    expect(out.get(key("sp", "ts-249"))?.value).toBe(49);
  });

  it("a failed request never hides the series of the other requests", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (items: Request[]) => {
      if (items.length === 100) throw new Error("first chunk failed");
      return items.map((item) => ({
        instanceId: item.instanceId,
        isString: false,
        datapoints: [{ timestamp: 1, value: 7 }],
      }));
    }) as never);
    const many = Array.from({ length: 101 }, (_, i) => ({ space: "sp", externalId: `ts-${i}` }));

    const out = await readLatestDatapoints(sdk, many);

    expect(out.get(key("sp", "ts-0"))).toBeNull();
    expect(out.get(key("sp", "ts-100"))?.value).toBe(7);
  });

  it("reports a failed read as failed, not as no value, and a series without a datapoint is not failed", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieveLatest).mockRejectedValue(
      Object.assign(new Error("bad"), { status: 400 })
    );
    const failures = { failedKeys: new Set<string>() };

    const out = await readLatestDatapoints(sdk, [{ space: "sp", externalId: "a" }], failures);

    expect(out.get(key("sp", "a"))).toBeNull();
    expect([...failures.failedKeys]).toEqual([key("sp", "a")]);

    vi.mocked(sdk.datapoints.retrieveLatest).mockResolvedValue([] as never);
    const ok = { failedKeys: new Set<string>() };
    await readLatestDatapoints(sdk, [{ space: "sp", externalId: "a" }], ok);
    expect(ok.failedKeys.size).toBe(0);
  });
});
