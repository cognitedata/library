import { describe, expect, it } from "vitest";

import {
  ASSET_CARD_BUILT_IN_FIELDS,
  ASSET_CARD_SECTION_FIELDS,
  CARD_SECTION_KEYS,
  RULE_DETAIL_FIELDS,
  RULE_DETAIL_KEYS,
  TIMESERIES_CARD_BUILT_IN_FIELDS,
  TIMESERIES_CARD_SECTION_FIELDS,
  buildCardFieldGroups,
  filterCardFieldGroups,
  isBuiltInCardFieldKey,
} from "./card-field-groups";

const defaultsOf = (fields: readonly { key: string; defaultVisible: boolean }[]) =>
  Object.fromEntries(fields.map((field) => [field.key, field.defaultVisible]));

describe("card-field-groups", () => {
  it("lists the sections each card renders", () => {
    expect(ASSET_CARD_SECTION_FIELDS.map((f) => f.label)).toEqual([
      "Linked time series",
      "Applied rules",
    ]);
    expect(TIMESERIES_CARD_SECTION_FIELDS.map((f) => f.label)).toEqual([
      "Latest value",
      "Trend",
      "Applied rules",
    ]);
  });

  it("turns sections, basis and reference on by default and the other rule details off", () => {
    expect(defaultsOf(TIMESERIES_CARD_BUILT_IN_FIELDS)).toEqual({
      [CARD_SECTION_KEYS.latestValue]: true,
      [CARD_SECTION_KEYS.trend]: true,
      [CARD_SECTION_KEYS.appliedRules]: true,
      [RULE_DETAIL_KEYS.basis]: true,
      [RULE_DETAIL_KEYS.documentReference]: true,
      [RULE_DETAIL_KEYS.description]: false,
      [RULE_DETAIL_KEYS.component]: false,
      [RULE_DETAIL_KEYS.units]: false,
    });
    expect(defaultsOf(ASSET_CARD_BUILT_IN_FIELDS)).toMatchObject({
      [CARD_SECTION_KEYS.linkedTimeSeries]: true,
      [CARD_SECTION_KEYS.appliedRules]: true,
    });
  });

  it("reads rule details from the metadata keys rule imports write", () => {
    expect(RULE_DETAIL_FIELDS.map((f) => [f.label, f.metadataKey])).toEqual([
      ["Basis", "basis"],
      ["Reference", "documentReference"],
      ["Description", "description"],
      ["Component", "component"],
      ["Units", "units"],
    ]);
  });

  it("recognises built-in keys but not view property identifiers", () => {
    expect(isBuiltInCardFieldKey(CARD_SECTION_KEYS.trend)).toBe(true);
    expect(isBuiltInCardFieldKey(RULE_DETAIL_KEYS.units)).toBe(true);
    expect(isBuiltInCardFieldKey("description")).toBe(false);
    expect(isBuiltInCardFieldKey("units")).toBe(false);
  });

  it("builds properties, sections and rule details groups", () => {
    const groups = buildCardFieldGroups(
      ["assetClass"],
      (key) => key.toUpperCase(),
      ASSET_CARD_SECTION_FIELDS
    );

    expect(groups.map((g) => g.title)).toEqual(["Properties", "Sections", "Rules"]);
    expect(groups[0].options).toEqual([
      { key: "assetClass", label: "ASSETCLASS", title: "assetClass", identifier: "assetClass" },
    ]);
    expect(groups[1].options[0].title).toBe("Section: Applied rules");
    expect(groups[2].options[2].title).toBe("Rule detail: Description");
    expect(groups[1].options.map((o) => o.key)).toEqual([
      CARD_SECTION_KEYS.appliedRules,
      CARD_SECTION_KEYS.linkedTimeSeries,
    ]);
    expect(groups[2].options.map((o) => o.label)).toEqual([
      "Basis",
      "Component",
      "Description",
      "Reference",
      "Units",
    ]);
  });

  it("lists every group alphabetically: case and accents ignored, numbers in natural order", () => {
    const labels: Record<string, string> = {
      tag10: "Tag 10",
      tag2: "Tag 2",
      zeta: "zeta",
      alpha: "Alpha",
      eclair: "Éclair",
      dup1: "Name",
      dup0: "Name",
    };
    const groups = buildCardFieldGroups(
      Object.keys(labels),
      (key) => labels[key],
      TIMESERIES_CARD_SECTION_FIELDS
    );
    expect(groups[0].options.map((o) => o.key)).toEqual([
      "alpha",
      "eclair",
      "dup0",
      "dup1",
      "tag2",
      "tag10",
      "zeta",
    ]);
    expect(groups[1].options.map((o) => o.label)).toEqual([
      "Applied rules",
      "Latest value",
      "Trend",
    ]);
    // The cards' own section order is not the picker's.
    expect(TIMESERIES_CARD_SECTION_FIELDS.map((f) => f.label)).toEqual([
      "Latest value",
      "Trend",
      "Applied rules",
    ]);
  });

  describe("filterCardFieldGroups", () => {
    const groups = buildCardFieldGroups(
      ["description", "assetClass"],
      (key) => (key === "assetClass" ? "Asset class" : "Description"),
      TIMESERIES_CARD_SECTION_FIELDS
    );

    it("returns every non-empty group for a blank query", () => {
      expect(filterCardFieldGroups(groups, "  ").map((g) => g.title)).toEqual([
        "Properties",
        "Sections",
        "Rules",
      ]);
    });

    it("matches labels across groups, case-insensitively", () => {
      const result = filterCardFieldGroups(groups, "DESCRIPTION");
      expect(result.map((g) => [g.title, g.options.map((o) => o.label)])).toEqual([
        ["Properties", ["Description"]],
        ["Rules", ["Description"]],
      ]);
    });

    it("hides groups without a matching field", () => {
      const result = filterCardFieldGroups(groups, "trend");
      expect(result.map((g) => g.title)).toEqual(["Sections"]);
      expect(result[0].options.map((o) => o.label)).toEqual(["Trend"]);
    });

    it("matches property identifiers as well as labels", () => {
      const result = filterCardFieldGroups(groups, "assetclass");
      expect(result.map((g) => g.title)).toEqual(["Properties"]);
    });

    it("never matches the internal rule: and section: keys", () => {
      // Only "Applied rules" has "rule" in its label; the five rule details don't.
      const rule = filterCardFieldGroups(groups, "rule");
      expect(rule.map((g) => [g.title, g.options.map((o) => o.label)])).toEqual([
        ["Sections", ["Applied rules"]],
      ]);
      expect(filterCardFieldGroups(groups, "section")).toEqual([]);
    });

    it("returns no groups when nothing matches", () => {
      expect(filterCardFieldGroups(groups, "no such field")).toEqual([]);
    });

    it("drops groups that have no fields at all", () => {
      const withoutProperties = buildCardFieldGroups([], (key) => key, ASSET_CARD_SECTION_FIELDS);
      expect(filterCardFieldGroups(withoutProperties, "").map((g) => g.title)).toEqual([
        "Sections",
        "Rules",
      ]);
    });
  });
});
