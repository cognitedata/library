import { createMockCogniteClient } from "@/test-utils/mockClient";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { instanceKey } from "./read-values";
import { readLatestDatapoints } from "./time-series-latest";

const key = (space: string, externalId: string) => instanceKey({ space, externalId });
const NOW = Date.UTC(2026, 5, 1, 12, 0, 0);

beforeEach(() => vi.spyOn(Date, "now").mockReturnValue(NOW));
afterEach(() => vi.restoreAllMocks());

describe("readLatestDatapoints", () => {
  it("sends each ref's own before, defaulting to Date.now()", async () => {
    const sdk = createMockCogniteClient();
    await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "a", before: NOW - 5_000 },
      { space: "sp", externalId: "b" },
    ]);

    expect(vi.mocked(sdk.datapoints.retrieveLatest).mock.calls[0]).toEqual([
      [
        { instanceId: { space: "sp", externalId: "a" }, before: NOW - 5_000 },
        { instanceId: { space: "sp", externalId: "b" }, before: NOW },
      ],
      { ignoreUnknownIds: true },
    ]);
  });

  it("assigns classic-id fallback results to the right series per before timestamp", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (
      items: Array<{ instanceId?: unknown; id?: number; before?: number }>
    ) =>
      items.flatMap((item) =>
        item.instanceId || item.id !== 7
          ? []
          : [
              {
                id: 7,
                isString: false,
                datapoints: [{ timestamp: new Date((item.before ?? 0) - 1), value: item.before }],
              },
            ]
      )) as never);

    const out = await readLatestDatapoints(sdk, [
      { space: "sp", externalId: "early", id: 7, before: NOW - 60_000 },
      { space: "sp", externalId: "late", id: 7, before: NOW - 1_000 },
      { space: "sp2", externalId: "early-copy", id: 7, before: NOW - 60_000 },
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
});
