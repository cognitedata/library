/**
 * Some time series carry a source unit whose UTF-8 bytes were decoded as Latin-1 upstream
 * ("Â°F" for "°F"). The data cannot be fixed here, so every place that shows a unit repairs it.
 */
import { buildLabelCandidates } from "@/Blueprint/Blueprint/timeseries-overlay.lib";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import { readLatestDatapoints } from "@/utils/cdf/data-sources/time-series-latest";
import { resolveTimeSeriesUnitLabel, resolveUnitLabel } from "@/utils/cdf/unit-label";
import { repairMisdecodedUtf8 } from "@/utils/text/repair-utf8";
import { describe, expect, it, vi } from "vitest";

describe("misdecoded unit text is repaired for display", () => {
  it("repairs the known examples and leaves valid text alone", () => {
    expect(repairMisdecodedUtf8("Â°F")).toBe("°F");
    expect(repairMisdecodedUtf8("mÂ³/h")).toBe("m³/h");
    expect(repairMisdecodedUtf8("Âµm")).toBe("µm");
    expect(repairMisdecodedUtf8("°F")).toBe("°F");
    expect(repairMisdecodedUtf8("Âx")).toBe("Âx");
  });

  it("the tag reads '275.26 °F' for a series whose source unit is 'Â°F'", async () => {
    const client = createMockCogniteClient({
      datapoints: {
        retrieveLatest: vi.fn().mockResolvedValue([
          {
            instanceId: { space: "sp", externalId: "ts-1" },
            isString: false,
            unit: "Â°F",
            datapoints: [{ timestamp: 1, value: 275.262 }],
          },
        ]),
      } as unknown as ReturnType<typeof createMockCogniteClient>["datapoints"],
    });
    const ref = { space: "sp", externalId: "ts-1" };
    const latest = (await readLatestDatapoints(client, [ref])).get(instanceKey(ref));

    const unit = resolveUnitLabel({ unit: latest?.unit, savedUnit: "" });

    expect(buildLabelCandidates(latest, unit)[0]).toBe("275.26 °F");
  });

  it("repairs a unit already saved on a chip and the source unit of a series", () => {
    expect(resolveUnitLabel({ unit: "", savedUnit: "Â°C" })).toBe("°C");
    expect(resolveTimeSeriesUnitLabel({ unit: null, sourceUnit: "Â°F" })).toBe("°F");
  });
});
