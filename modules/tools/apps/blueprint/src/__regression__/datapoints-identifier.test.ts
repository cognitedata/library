/**
 * REGRESSION: datapoint identifier resolution must prefer DMS instanceId over stale sourceId.
 *
 * History: Timeseries with both sourceId and instanceId failed datapoint retrieval when sourceId
 * pointed at a deleted or renamed CDF resource. Populate modal also showed duplicate rows when
 * the same timeseries was linked via multiple asset refs.
 *
 * LOCK: datapointRetrieveCandidatesForInstance order and dedup keys must not regress.
 */

import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { datapointRetrieveCandidatesForInstance } from "@/utils/timeseries";
import { describe, expect, it } from "vitest";

describe("datapointRetrieveCandidatesForInstance", () => {
  it("uses instanceId first when DMS space is known (no legacy sourceId retry)", () => {
    const ts: CogniteTimeSeriesInstance = {
      externalId: "copy-ts-dms-ext",
      space: "my-space",
      sourceId: "SITE_A.L4.CO.CDP3L309",
    };

    const candidates = datapointRetrieveCandidatesForInstance(ts, 0);
    const externalIds = candidates
      .filter((c): c is { externalId: string; before: number } => "externalId" in c)
      .map((c) => c.externalId);

    expect(candidates[0]).toMatchObject({
      instanceId: { space: "my-space", externalId: "copy-ts-dms-ext" },
    });
    expect(externalIds).not.toContain("SITE_A.L4.CO.CDP3L309");
  });

  it("uses sourceId before externalId fallback when instanceId is unavailable", () => {
    const ts: CogniteTimeSeriesInstance = {
      externalId: "ts-dms-ext",
      space: "unknown",
      sourceId: "legacy-cdf-ext",
    };

    const candidates = datapointRetrieveCandidatesForInstance(ts, 0);
    expect(candidates).toHaveLength(2);
    expect(candidates[0]).toMatchObject({ externalId: "legacy-cdf-ext", before: 0 });
    expect(candidates[1]).toMatchObject({ externalId: "ts-dms-ext", before: 0 });
  });

  it("does not emit duplicate candidates when sourceId matches externalId", () => {
    const ts: CogniteTimeSeriesInstance = {
      externalId: "same-ext",
      space: "my-space",
      sourceId: "same-ext",
    };

    const candidates = datapointRetrieveCandidatesForInstance(ts, 0);
    expect(candidates).toHaveLength(1);
    expect(candidates[0]).toMatchObject({
      instanceId: { space: "my-space", externalId: "same-ext" },
      before: 0,
    });
  });

  it("falls back to externalId when no id, sourceId, or valid space", () => {
    const ts: CogniteTimeSeriesInstance = {
      externalId: "only-ext",
      space: "unknown",
    };

    const candidates = datapointRetrieveCandidatesForInstance(ts, 0);
    expect(candidates).toHaveLength(1);
    expect(candidates[0]).toMatchObject({ externalId: "only-ext", before: 0 });
  });

  it("does not add legacy sourceId or plain externalId when instanceId is queued", () => {
    const ts: CogniteTimeSeriesInstance = {
      externalId: "copy-ts-1",
      space: "my-space",
      sourceId: "legacy-cdf-ext",
    };

    const candidates = datapointRetrieveCandidatesForInstance(ts, 0);
    const externalIds = candidates
      .filter((c): c is { externalId: string; before: number } => "externalId" in c)
      .map((c) => c.externalId);

    expect(candidates).toHaveLength(1);
    expect(candidates[0]).toMatchObject({
      instanceId: { space: "my-space", externalId: "copy-ts-1" },
    });
    expect(externalIds).toEqual([]);
  });
});
