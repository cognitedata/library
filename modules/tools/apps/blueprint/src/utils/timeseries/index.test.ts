import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { describe, expect, it } from "vitest";
import { datapointRetrieveCandidatesForInstance, formatValue } from "./index";

function ts(partial: Partial<CogniteTimeSeriesInstance> = {}): CogniteTimeSeriesInstance {
  return { externalId: "ts-1", space: "sp_ts", ...partial };
}

describe("timeseries utilities", () => {
  it("orders instanceId then numeric ids, deduplicating and skipping invalid ids", () => {
    const candidates = datapointRetrieveCandidatesForInstance(
      ts({ id: 10, sourceId: "20", externalId: "ts-1" }),
      1000
    );
    expect(candidates.map((c) => ("id" in c ? `id:${c.id}` : "inst"))).toEqual([
      "inst",
      "id:10",
      "id:20",
    ]);

    expect(
      datapointRetrieveCandidatesForInstance(ts({ id: 5, sourceId: "5" }), 500).filter(
        (c) => "id" in c
      )
    ).toHaveLength(1);
    expect(
      datapointRetrieveCandidatesForInstance(ts({ id: -1, sourceId: "NaN" }), 1).filter(
        (c) => "id" in c
      )
    ).toHaveLength(0);
  });

  it("falls back to externalId when space is unknown", () => {
    const candidates = datapointRetrieveCandidatesForInstance(
      ts({ space: "unknown", externalId: "only-ext" }),
      1
    );
    expect(candidates).toEqual([{ externalId: "only-ext", before: 1 }]);
  });

  it("formats numeric values with decimals and optional unit", () => {
    expect(formatValue(12.345)).toBe("12.35");
    expect(formatValue(12.345, 1, "bar")).toBe("12.3 bar");
  });
});
