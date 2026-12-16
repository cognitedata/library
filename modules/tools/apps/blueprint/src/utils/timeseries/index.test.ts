import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { describe, expect, it, vi } from "vitest";
import {
  datapointRetrieveCandidatesForInstance,
  datapointsRetrieveItemForInstance,
  fetchAggregatedDatapoints,
  fetchTimeSeriesDatapoints,
  formatValue,
} from "./index";

function ts(partial: Partial<CogniteTimeSeriesInstance> = {}): CogniteTimeSeriesInstance {
  return {
    externalId: "ts-1",
    space: "sp_ts",
    ...partial,
  };
}

describe("timeseries utilities", () => {
  describe("datapointRetrieveCandidatesForInstance", () => {
    it("prefers instanceId then numeric id before legacy externalId", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ id: 10, sourceId: "20", externalId: "ts-1" }),
        1000
      );
      expect(candidates.map((c) => ("id" in c ? `id:${c.id}` : "other"))).toEqual([
        "other",
        "id:10",
        "id:20",
      ]);
    });

    it("deduplicates numeric id and sourceId", () => {
      const candidates = datapointRetrieveCandidatesForInstance(ts({ id: 5, sourceId: "5" }), 500);
      expect(candidates.filter((c) => "id" in c)).toHaveLength(1);
    });

    it("skips unknown space for instanceId candidate", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ space: "unknown", externalId: "only-ext" }),
        1
      );
      expect(candidates.some((c) => "instanceId" in c)).toBe(false);
      expect(candidates[0]).toEqual({ externalId: "only-ext", before: 1 });
    });

    it("skips non-finite and non-positive numeric ids", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ id: -1, sourceId: "NaN", externalId: "ts-1" }),
        1
      );
      expect(candidates.filter((c) => "id" in c)).toHaveLength(0);
    });

    it("skips invalid numeric id and whitespace sourceId", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ id: 0, sourceId: "   ", externalId: "ts-1" }),
        1
      );
      expect(candidates.filter((c) => "id" in c)).toHaveLength(0);
      expect(candidates.some((c) => "instanceId" in c)).toBe(true);
    });

    it("skips legacy string sourceId when it matches externalId", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ sourceId: "same-id", externalId: "same-id" }),
        1
      );
      expect(candidates).toHaveLength(1);
      expect(candidates[0]).toMatchObject({
        instanceId: { space: "sp_ts", externalId: "same-id" },
        before: 1,
      });
    });

    it("does not add legacy string sourceId when instanceId is available", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ sourceId: "legacy-ext", externalId: "ts-1" }),
        1
      );
      const keys = candidates.map((c) =>
        "instanceId" in c
          ? `inst:${c.instanceId.externalId}`
          : "externalId" in c
            ? `ext:${c.externalId}`
            : "id"
      );
      expect(keys).toEqual(["inst:ts-1"]);
    });
  });

  describe("datapointsRetrieveItemForInstance", () => {
    it("uses instanceId when space is known", () => {
      expect(datapointsRetrieveItemForInstance(ts({ externalId: "fallback" }), 0)).toEqual({
        instanceId: { space: "sp_ts", externalId: "fallback" },
        before: 0,
      });
    });

    it("falls back to externalId when no candidates are produced", () => {
      expect(
        datapointsRetrieveItemForInstance(ts({ externalId: "only-ext", space: "unknown" }), 99)
      ).toEqual({ externalId: "only-ext", before: 99 });
    });

    it("adds legacy string sourceId only when instanceId is unavailable", () => {
      const candidates = datapointRetrieveCandidatesForInstance(
        ts({ sourceId: "legacy-ts", externalId: "ts-1", space: "unknown" }),
        1
      );
      expect(candidates.some((c) => "externalId" in c && c.externalId === "legacy-ts")).toBe(true);
    });
  });

  describe("formatValue", () => {
    it("formats with optional unit", () => {
      expect(formatValue(1.2345, 2)).toBe("1.23");
      expect(formatValue(1.2, 1, "bar")).toBe("1.2 bar");
    });
  });

  describe("fetchTimeSeriesDatapoints", () => {
    it("maps raw datapoints from retrieve response", async () => {
      const retrieve = vi.fn().mockResolvedValue([
        {
          datapoints: [
            { timestamp: 1, value: 10 },
            { timestamp: 2, value: 20 },
          ],
        },
      ]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });

      const points = await fetchTimeSeriesDatapoints(client, "ts-1");

      expect(points).toEqual([
        { timestamp: 1, value: 10 },
        { timestamp: 2, value: 20 },
      ]);
    });

    it("returns empty array when retrieve response has no datapoints", async () => {
      const retrieve = vi.fn().mockResolvedValue([{}]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });
      await expect(fetchTimeSeriesDatapoints(client, "ts-1")).resolves.toEqual([]);
    });

    it("resolves instance-based series and maps string timestamps", async () => {
      const retrieve = vi.fn().mockResolvedValue([
        {
          datapoints: [{ timestamp: "2024-01-01T00:00:00.000Z", value: 10 }, { timestamp: 2 }],
        },
      ]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });

      const points = await fetchTimeSeriesDatapoints(client, ts({ externalId: "ts-inst" }));
      expect(points[0]?.timestamp).toBe(new Date("2024-01-01T00:00:00.000Z").getTime());
      expect(points[1]?.value).toBe(0);
      expect(retrieve).toHaveBeenCalledWith(
        expect.objectContaining({
          items: [{ instanceId: { space: "sp_ts", externalId: "ts-inst" } }],
        })
      );
    });
  });

  describe("fetchAggregatedDatapoints", () => {
    it("returns empty array for string time series 400 without logging as fatal", async () => {
      const retrieve = vi.fn().mockRejectedValue({
        code: 400,
        message: "String time series do not support aggregates",
      });
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });

      await expect(fetchAggregatedDatapoints(client, "string-ts")).resolves.toEqual([]);
    });

    it("maps aggregate fields from retrieve response", async () => {
      const retrieve = vi.fn().mockResolvedValue([
        {
          datapoints: [
            {
              timestamp: 1,
              average: 2,
              min: 1,
              max: 3,
              count: 4,
              sum: 8,
            },
          ],
        },
      ]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });

      await expect(fetchAggregatedDatapoints(client, "ts-1")).resolves.toEqual([
        { timestamp: 1, average: 2, min: 1, max: 3, count: 4, sum: 8 },
      ]);
    });

    it("returns empty array for unexpected aggregate errors", async () => {
      const retrieve = vi.fn().mockRejectedValue({ code: 500, message: "boom" });
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });
      await expect(fetchAggregatedDatapoints(client, "ts-1")).resolves.toEqual([]);
    });

    it("maps interpolation fields for instance-based series", async () => {
      const retrieve = vi.fn().mockResolvedValue([
        {
          datapoints: [
            {
              timestamp: "2024-01-02T00:00:00.000Z",
              average: 1,
              interpolation: 2,
              stepInterpolation: 3,
              count: "ignored",
            },
          ],
        },
      ]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });

      await expect(
        fetchAggregatedDatapoints(client, ts({ externalId: "ts-inst" }), {
          aggregates: ["average", "interpolation", "stepInterpolation"],
        })
      ).resolves.toEqual([
        {
          timestamp: new Date("2024-01-02T00:00:00.000Z").getTime(),
          average: 1,
          interpolation: 2,
          stepInterpolation: 3,
        },
      ]);
    });
  });

  describe("datapoint reads by numeric id and empty aggregates", () => {
    it("uses numeric id path for instance datapoints retrieve", async () => {
      const retrieve = vi.fn().mockResolvedValue([{ datapoints: [{ timestamp: 1, value: 99 }] }]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });

      const points = await fetchTimeSeriesDatapoints(
        client,
        ts({ id: 42, space: "unknown", externalId: "ts-id" })
      );
      expect(points).toEqual([{ timestamp: 1, value: 99 }]);
      expect(retrieve).toHaveBeenCalledWith(expect.objectContaining({ items: [{ id: 42 }] }));
    });

    it("returns empty array when aggregated retrieve has no datapoints", async () => {
      const retrieve = vi.fn().mockResolvedValue([{}]);
      const client = createMockCogniteClient({
        datapoints: { retrieve } as unknown as typeof client.datapoints,
      });
      await expect(fetchAggregatedDatapoints(client, "ts-1")).resolves.toEqual([]);
    });
  });
});
