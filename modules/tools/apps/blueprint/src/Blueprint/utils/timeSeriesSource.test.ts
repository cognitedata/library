import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { describe, expect, it } from "vitest";
import {
  dedupeTimeSeriesInstances,
  dropHiddenDuplicateCopies,
  externalIdsNeedingDataLookup,
  groupByTag,
  hiddenDuplicatePrefix,
  selectCanonicalByTag,
  selectCanonicalFromGroup,
  timeSeriesTag,
} from "./timeSeriesSource";

/** The prefix a project marks its duplicate copies with (`customerConfig.hiddenTimeSeriesPrefixes`). */
const PREFIXES = ["copy-"];

function ts(
  partial: Partial<CogniteTimeSeriesInstance> & { externalId: string }
): CogniteTimeSeriesInstance {
  return {
    space: "cdf_cdm",
    ...partial,
  } as CogniteTimeSeriesInstance;
}

describe("timeSeriesSource", () => {
  it("timeSeriesTag prefers name over externalId", () => {
    expect(timeSeriesTag(ts({ externalId: "copy-tag", name: "PLANT.TI.101" }))).toBe(
      "PLANT.TI.101"
    );
  });

  it("groupByTag groups instances sharing a display name", () => {
    const groups = groupByTag([
      ts({ externalId: "copy-PLANT.TI.101", name: "PLANT.TI.101" }),
      ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" }),
      ts({ externalId: "other", name: "OTHER" }),
    ]);
    expect(groups.get("PLANT.TI.101")).toHaveLength(2);
    expect(groups.get("OTHER")).toHaveLength(1);
  });

  it("hiddenDuplicatePrefix matches configured prefixes case-insensitively", () => {
    expect(hiddenDuplicatePrefix("COPY-PLANT.TI.101", PREFIXES)).toBe("copy-");
    expect(hiddenDuplicatePrefix("PLANT.TI.101", PREFIXES)).toBeNull();
    expect(hiddenDuplicatePrefix("copy-PLANT.TI.101", [])).toBeNull();
  });

  it("selectCanonicalFromGroup prefers the instance with data when neither is a copy", () => {
    const withData = ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" });
    const withoutData = ts({ externalId: "PLANT.TI.101-alt", name: "PLANT.TI.101" });
    const hasDataByExternalId = new Map([
      ["PLANT.TI.101", true],
      ["PLANT.TI.101-alt", false],
    ]);

    expect(
      selectCanonicalFromGroup([withoutData, withData], {
        hasDataByExternalId,
        hiddenPrefixes: PREFIXES,
      })?.externalId
    ).toBe("PLANT.TI.101");
  });

  it("selectCanonicalFromGroup prefers the original over a copy even when the copy has data", () => {
    const copy = ts({ externalId: "copy-PLANT.TI.101", name: "PLANT.TI.101" });
    const original = ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" });
    const hasDataByExternalId = new Map([
      ["copy-PLANT.TI.101", true],
      ["PLANT.TI.101", false],
    ]);

    expect(
      selectCanonicalFromGroup([copy, original], { hasDataByExternalId, hiddenPrefixes: PREFIXES })
        ?.externalId
    ).toBe("PLANT.TI.101");
  });

  it("selectCanonicalFromGroup treats prefixed ids as ordinary when no prefix is configured", () => {
    const copy = ts({ externalId: "copy-PLANT.TI.101", name: "PLANT.TI.101" });
    const original = ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" });
    const hasDataByExternalId = new Map([
      ["copy-PLANT.TI.101", true],
      ["PLANT.TI.101", false],
    ]);

    expect(
      selectCanonicalFromGroup([copy, original], { hasDataByExternalId, hiddenPrefixes: [] })
        ?.externalId
    ).toBe("copy-PLANT.TI.101");
  });

  it("selectCanonicalFromGroup falls back to the original when neither has data", () => {
    const copy = ts({ externalId: "copy-PLANT.TI.101", name: "PLANT.TI.101" });
    const original = ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" });

    expect(
      selectCanonicalFromGroup([copy, original], { hiddenPrefixes: PREFIXES })?.externalId
    ).toBe("PLANT.TI.101");
  });

  it("selectCanonicalFromGroup prefers canvas externalId match when data is tied", () => {
    const migrated = ts({ externalId: "PLANT.TI.101-v2", name: "PLANT.TI.101" });
    const legacy = ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" });

    expect(
      selectCanonicalFromGroup([migrated, legacy], {
        canvasExternalIds: new Set(["PLANT.TI.101"]),
        hiddenPrefixes: PREFIXES,
      })?.externalId
    ).toBe("PLANT.TI.101");
  });

  it("dropHiddenDuplicateCopies removes a copy when the original exists", () => {
    const result = dropHiddenDuplicateCopies(
      [
        ts({ externalId: "PLANT.FI.703", name: "PLANT.FI.703" }),
        ts({ externalId: "copy-PLANT.FI.703", name: "copy-PLANT.FI.703" }),
      ],
      PREFIXES
    );

    expect(result).toHaveLength(1);
    expect(result[0]?.externalId).toBe("PLANT.FI.703");
  });

  it("dropHiddenDuplicateCopies keeps everything when no prefix is configured", () => {
    const series = [
      ts({ externalId: "PLANT.FI.703", name: "PLANT.FI.703" }),
      ts({ externalId: "copy-PLANT.FI.703", name: "copy-PLANT.FI.703" }),
    ];
    expect(dropHiddenDuplicateCopies(series, [])).toEqual(series);
  });

  it("dropHiddenDuplicateCopies keeps distinct series", () => {
    const result = dropHiddenDuplicateCopies(
      [ts({ externalId: "PI-101", name: "PI-101" }), ts({ externalId: "PI-102", name: "PI-102" })],
      PREFIXES
    );

    expect(result).toHaveLength(2);
    expect(result.map((r) => r.externalId).sort()).toEqual(["PI-101", "PI-102"]);
  });

  it("dropHiddenDuplicateCopies keeps a copy that has no original", () => {
    const result = dropHiddenDuplicateCopies(
      [ts({ externalId: "copy-orphan-only", name: "copy-orphan-only" })],
      PREFIXES
    );

    expect(result).toHaveLength(1);
    expect(result[0]?.externalId).toBe("copy-orphan-only");
  });

  it("dedupeTimeSeriesInstances drops copies and exact space:externalId duplicates", () => {
    const result = dedupeTimeSeriesInstances(
      [
        ts({ externalId: "PI-101" }),
        ts({ externalId: "copy-PI-101", name: "copy-PI-101" }),
        ts({ externalId: "PI-101" }),
      ],
      PREFIXES
    );

    expect(result).toHaveLength(1);
    expect(result[0]?.externalId).toBe("PI-101");
  });

  it("selectCanonicalByTag returns one instance per tag", () => {
    const result = selectCanonicalByTag(
      [
        ts({ externalId: "copy-PLANT.TI.101", name: "PLANT.TI.101" }),
        ts({ externalId: "PLANT.TI.101", name: "PLANT.TI.101" }),
        ts({ externalId: "other", name: "OTHER" }),
      ],
      { hiddenPrefixes: PREFIXES }
    );

    expect(result).toHaveLength(2);
    expect(result.map((r) => timeSeriesTag(r)).sort()).toEqual(["OTHER", "PLANT.TI.101"]);
    expect(result.find((r) => timeSeriesTag(r) === "PLANT.TI.101")?.externalId).toBe(
      "PLANT.TI.101"
    );
  });

  it("selectCanonicalByTag drops copies even when display names differ", () => {
    const result = selectCanonicalByTag(
      [
        ts({ externalId: "copy-PLANT.FI.703", name: "copy-PLANT.FI.703" }),
        ts({ externalId: "PLANT.FI.703", name: "PLANT.FI.703" }),
      ],
      { hiddenPrefixes: PREFIXES }
    );

    expect(result).toHaveLength(1);
    expect(result[0]?.externalId).toBe("PLANT.FI.703");
  });

  it("externalIdsNeedingDataLookup only includes tied tags", () => {
    const ids = externalIdsNeedingDataLookup([
      ts({ externalId: "copy-A", name: "A" }),
      ts({ externalId: "A", name: "A" }),
      ts({ externalId: "solo", name: "SOLO" }),
    ]);
    expect(ids.sort()).toEqual(["A", "copy-A"]);
  });
});
