import { describe, expect, it } from "vitest";
import { resolveTimeSeriesUnitLabel, resolveUnitLabel } from "./unit-label";

const catalog = new Map([
  ["pressure:psi", "psi"],
  ["temperature:deg_c", "°C"],
  ["blank:symbol", "  "],
]);

describe("resolveUnitLabel", () => {
  it("prefers the catalog symbol of unitExternalId", () => {
    expect(
      resolveUnitLabel(
        { unitExternalId: "temperature:deg_c", unit: "degC", savedUnit: "C" },
        catalog
      )
    ).toBe("°C");
  });

  it("falls back to the unit text when the catalog has no entry", () => {
    expect(
      resolveUnitLabel({ unitExternalId: "unknown:unit", unit: " bar ", savedUnit: "x" }, catalog)
    ).toBe("bar");
    expect(resolveUnitLabel({ unit: "bar" })).toBe("bar");
    expect(resolveUnitLabel({ unitExternalId: "blank:symbol", unit: "bar" }, catalog)).toBe("bar");
  });

  it("falls back to the saved unit last", () => {
    expect(resolveUnitLabel({ unit: "", savedUnit: " m3/h " })).toBe("m3/h");
    expect(resolveUnitLabel({ unitExternalId: "unknown", savedUnit: "kg" }, catalog)).toBe("kg");
  });

  it("repairs unit text that was misdecoded upstream, from every text source", () => {
    expect(resolveUnitLabel({ unit: "Â°F" })).toBe("°F");
    expect(resolveUnitLabel({ unit: "", savedUnit: "mÂ³/h" })).toBe("m³/h");
    expect(
      resolveUnitLabel(
        { unitExternalId: "bad:symbol", unit: "x" },
        new Map([["bad:symbol", "Âµm"]])
      )
    ).toBe("µm");
    expect(resolveUnitLabel({ unit: "°F" })).toBe("°F");
  });

  it("ignores empty and non-text inputs", () => {
    expect(resolveUnitLabel({})).toBeUndefined();
    expect(resolveUnitLabel({ unit: "  ", savedUnit: "" }, catalog)).toBeUndefined();
    expect(
      resolveUnitLabel(
        {
          unitExternalId: { space: "cdf_cdm_units", externalId: "pressure:psi" },
          unit: { externalId: "pressure:psi" },
          savedUnit: 42,
        },
        catalog
      )
    ).toBeUndefined();
    expect(resolveUnitLabel({ unit: { x: 1 }, savedUnit: "psi" })).toBe("psi");
  });

  it("repairs before trimming, so a misread no-break space is kept in the repair", () => {
    expect(resolveUnitLabel({ unit: "m\u00c2\u00a0" })).toBe("m");
  });

  it("treats placeholder unit texts as no unit", () => {
    for (const placeholder of ["no value", "No Value", "unknown", "none", "N/A", "?"]) {
      expect(resolveUnitLabel({ unit: placeholder })).toBeUndefined();
      expect(resolveUnitLabel({ savedUnit: placeholder })).toBeUndefined();
    }
    expect(resolveUnitLabel({ unit: "no value", savedUnit: "psi" })).toBe("psi");
    expect(resolveUnitLabel({ unit: "µ?" })).toBe("µ?");
  });
});

describe("resolveTimeSeriesUnitLabel", () => {
  it("reads unitExternalId from the instance or from legacy metadata", () => {
    expect(resolveTimeSeriesUnitLabel({ unitExternalId: "pressure:psi" }, catalog)).toBe("psi");
    expect(
      resolveTimeSeriesUnitLabel({ metadata: { unitExternalId: "temperature:deg_c" } }, catalog)
    ).toBe("°C");
  });

  it("uses the externalId of a unit relation with the catalog, then the source unit text", () => {
    const relation = { space: "cdf_cdm_units", externalId: "pressure:psi" };
    expect(resolveTimeSeriesUnitLabel({ unit: relation, sourceUnit: "PSI_G" }, catalog)).toBe(
      "psi"
    );
    expect(resolveTimeSeriesUnitLabel({ unit: relation, sourceUnit: "PSI_G" })).toBe("PSI_G");
    expect(resolveTimeSeriesUnitLabel({ unit: null, sourceUnit: "Â°F" }, catalog)).toBe("°F");
    expect(resolveTimeSeriesUnitLabel({ unit: relation }, new Map())).toBeUndefined();
  });

  it("uses the unit text, then the saved unit, and copes with a missing series", () => {
    expect(resolveTimeSeriesUnitLabel({ unit: "bar" }, catalog, "psi")).toBe("bar");
    expect(resolveTimeSeriesUnitLabel({}, catalog, "psi")).toBe("psi");
    expect(resolveTimeSeriesUnitLabel(undefined, catalog, "psi")).toBe("psi");
    expect(resolveTimeSeriesUnitLabel({ metadata: "x" }, catalog)).toBeUndefined();
  });

  it("skips an empty unitExternalId and uses the next reference", () => {
    expect(
      resolveTimeSeriesUnitLabel(
        { unitExternalId: "", metadata: { unitExternalId: "pressure:psi" } },
        catalog
      )
    ).toBe("psi");
  });
});
