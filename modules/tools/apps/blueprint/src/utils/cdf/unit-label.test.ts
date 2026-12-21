import { describe, expect, it } from "vitest";
import { resolveTimeSeriesUnitLabel, resolveUnitLabel } from "./unit-label";

const catalog = new Map([
  ["pressure:psi", "psi"],
  ["temperature:deg_c", "°C"],
  ["blank:symbol", "  "],
]);

describe("resolveUnitLabel", () => {
  it("prefers catalog symbol, falls back to unit text then savedUnit", () => {
    expect(
      resolveUnitLabel(
        { unitExternalId: "temperature:deg_c", unit: "degC", savedUnit: "C" },
        catalog
      )
    ).toBe("°C");
    expect(resolveUnitLabel({ unitExternalId: "unknown:unit", unit: " bar " }, catalog)).toBe(
      "bar"
    );
    expect(resolveUnitLabel({ unit: "", savedUnit: " m3/h " })).toBe("m3/h");
  });

  it("repairs misdecoded UTF-8 and ignores placeholders or non-strings", () => {
    expect(resolveUnitLabel({ unit: "Â°F" })).toBe("°F");
    expect(resolveUnitLabel({ unit: "", savedUnit: "mÂ³/h" })).toBe("m³/h");
    expect(resolveUnitLabel({ unit: "no value", savedUnit: "psi" })).toBe("psi");
    expect(resolveUnitLabel({ unit: "N/A" })).toBeUndefined();
    expect(resolveUnitLabel({ unit: { x: 1 }, savedUnit: "psi" })).toBe("psi");
  });
});

describe("resolveTimeSeriesUnitLabel", () => {
  it("resolves unitExternalId, relation, sourceUnit, and savedUnit fallback", () => {
    const relation = { space: "cdf_cdm_units", externalId: "pressure:psi" };
    expect(resolveTimeSeriesUnitLabel({ unitExternalId: "pressure:psi" }, catalog)).toBe("psi");
    expect(resolveTimeSeriesUnitLabel({ unit: relation, sourceUnit: "PSI_G" }, catalog)).toBe(
      "psi"
    );
    expect(resolveTimeSeriesUnitLabel({ unit: relation, sourceUnit: "PSI_G" })).toBe("PSI_G");
    expect(resolveTimeSeriesUnitLabel(undefined, catalog, "psi")).toBe("psi");
  });
});
