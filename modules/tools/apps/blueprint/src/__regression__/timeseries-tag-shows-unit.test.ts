/**
 * The navy time series tag on the blueprint reads "<value> <unit>" (e.g. `42.7 psi`), also for
 * chips that never saved a unit. Chips of CogniteTimeSeries carry an empty `coreTimeseriesUnit`;
 * the unit comes from the latest-value response (unit / unitExternalId) and the Units catalog.
 */
import { buildLabelCandidates } from "@/Blueprint/Blueprint/timeseries-overlay.lib";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import { readLatestDatapoints } from "@/utils/cdf/data-sources/time-series-latest";
import { resolveUnitLabel } from "@/utils/cdf/unit-label";
import { describe, expect, it, vi } from "vitest";

describe("time series tag shows the unit", () => {
  const retrieveLatest = vi.fn().mockResolvedValue([
    {
      instanceId: { space: "sp", externalId: "ts-1" },
      isString: false,
      unit: "PSI_G",
      unitExternalId: "pressure:psi",
      datapoints: [{ timestamp: 1, value: 42.7 }],
    },
  ]);
  const client = createMockCogniteClient({
    datapoints: { retrieveLatest } as unknown as ReturnType<
      typeof createMockCogniteClient
    >["datapoints"],
  });
  const catalog = new Map([["pressure:psi", "psi"]]);

  it("first label of a chip with an empty saved unit is value plus the catalog symbol", async () => {
    const ref = { space: "sp", externalId: "ts-1" };
    const latest = (await readLatestDatapoints(client, [ref])).get(instanceKey(ref));

    const unit = resolveUnitLabel(
      { unitExternalId: latest?.unitExternalId, unit: latest?.unit, savedUnit: "" },
      catalog
    );

    expect(buildLabelCandidates(latest, unit)[0]).toBe("42.70 psi");
    expect(buildLabelCandidates(latest, unit)).toContain("42.7 psi");
  });

  it("keeps the unit text of the series while the catalog is not loaded", async () => {
    const ref = { space: "sp", externalId: "ts-1" };
    const latest = (await readLatestDatapoints(client, [ref])).get(instanceKey(ref));

    const unit = resolveUnitLabel(
      { unitExternalId: latest?.unitExternalId, unit: latest?.unit, savedUnit: "" },
      new Map()
    );

    expect(buildLabelCandidates(latest, unit)[0]).toBe("42.70 PSI_G");
  });
});
