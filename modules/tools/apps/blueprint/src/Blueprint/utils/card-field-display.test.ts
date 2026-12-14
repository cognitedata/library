import { describe, expect, it } from "vitest";

import { formatAbsoluteTimestamp } from "@/utils/datetime";

import {
  CARD_FIELD_JSON_MAX_LENGTH,
  collectDirectRelationRefs,
  formatCardFieldValue,
  labelForCardFieldKey,
} from "./card-field-display";

describe("formatCardFieldValue", () => {
  it("treats missing, blank and empty values as empty", () => {
    expect(formatCardFieldValue(undefined)).toBeUndefined();
    expect(formatCardFieldValue(null)).toBeUndefined();
    expect(formatCardFieldValue("")).toBeUndefined();
    expect(formatCardFieldValue("   ")).toBeUndefined();
    expect(formatCardFieldValue([])).toBeUndefined();
    expect(formatCardFieldValue([null, "  "])).toBeUndefined();
  });

  it("trims strings and leaves other strings as they are", () => {
    expect(formatCardFieldValue("  hello ")).toBe("hello");
    expect(formatCardFieldValue("2024-01-02 pump")).toBe("2024-01-02 pump");
    expect(formatCardFieldValue("12345")).toBe("12345");
  });

  it("formats numbers with sensible precision and no unit", () => {
    expect(formatCardFieldValue(42)).toBe("42");
    expect(formatCardFieldValue(0)).toBe("0");
    expect(formatCardFieldValue(2.5)).toBe("2.5");
    expect(formatCardFieldValue(1.23456)).toBe("1.235");
    expect(formatCardFieldValue(-1.0004)).toBe("-1");
    expect(formatCardFieldValue(0.000123456)).toBe("0.000123");
    expect(formatCardFieldValue(Number.NaN)).toBe("NaN");
  });

  it("says Yes or No for booleans", () => {
    expect(formatCardFieldValue(true)).toBe("Yes");
    expect(formatCardFieldValue(false)).toBe("No");
  });

  it("formats DMS timestamps and dates in local time", () => {
    const iso = "2024-01-02T03:04:05.000Z";
    expect(formatCardFieldValue(iso)).toBe(formatAbsoluteTimestamp(Date.parse(iso)));
    expect(formatCardFieldValue("2024-01-02T03:04:05+02:00")).toBe(
      formatAbsoluteTimestamp(Date.parse("2024-01-02T03:04:05+02:00"))
    );
    expect(formatCardFieldValue("2024-01-02")).toBe(
      new Date(2024, 0, 2).toLocaleString(undefined, {
        year: "numeric",
        month: "short",
        day: "numeric",
      })
    );
    // No time zone: not a DMS timestamp, so not reformatted.
    expect(formatCardFieldValue("2024-01-02T03:04:05")).toBe("2024-01-02T03:04:05");
  });

  it("shows a direct relation's name when known, else its external id", () => {
    const ref = { space: "sp", externalId: "pump-1" };
    expect(formatCardFieldValue(ref)).toBe("pump-1");
    expect(formatCardFieldValue({ externalId: "asset-1" })).toBe("asset-1");
    expect(
      formatCardFieldValue(ref, { relationNames: new Map([["sp:pump-1", "Feed pump"]]) })
    ).toBe("Feed pump");
  });

  it("formats every element of an array and keeps mixed values", () => {
    expect(formatCardFieldValue([{ externalId: "a" }, { externalId: "b" }])).toBe("a, b");
    expect(formatCardFieldValue([true, false])).toBe("Yes, No");
    expect(formatCardFieldValue(["x", 1.5, { space: "s", externalId: "e" }, null, ""])).toBe(
      "x, 1.5, e"
    );
    expect(formatCardFieldValue([{ a: 1 }])).toBe('{"a":1}');
  });

  it("shows other objects as compact JSON, cut at the limit", () => {
    expect(formatCardFieldValue({ revision: 3 })).toBe('{"revision":3}');
    const long = formatCardFieldValue({ text: "x".repeat(500) }) ?? "";
    expect(long).toHaveLength(CARD_FIELD_JSON_MAX_LENGTH + 1);
    expect(long.endsWith("…")).toBe(true);
  });

  it("never shows [object Object] for objects JSON can't encode", () => {
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(formatCardFieldValue(circular)).toBe("{…}");
  });
});

describe("collectDirectRelationRefs", () => {
  it("collects the relation targets of the given keys, de-duplicated", () => {
    expect(
      collectDirectRelationRefs(
        {
          parent: { space: "sp", externalId: "root" },
          assets: [{ space: "sp", externalId: "a" }, { space: "sp", externalId: "root" }, "text"],
          other: { space: "sp", externalId: "skipped" },
          bare: { externalId: "no-space" },
          name: "Pump",
        },
        ["parent", "assets", "bare", "name", "missing"]
      )
    ).toEqual([
      { space: "sp", externalId: "root" },
      { space: "sp", externalId: "a" },
    ]);
    expect(collectDirectRelationRefs(undefined, ["parent"])).toEqual([]);
  });
});

describe("labelForCardFieldKey", () => {
  it("prefers the DMS display name", () => {
    expect(labelForCardFieldKey("assetClass", "Asset class")).toBe("Asset class");
    expect(labelForCardFieldKey("assetClass")).toBe("Asset Class");
  });
});
