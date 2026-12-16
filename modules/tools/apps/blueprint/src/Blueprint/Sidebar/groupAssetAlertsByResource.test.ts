import { describe, expect, it } from "vitest";

import {
  type AssetAlertRow,
  groupAssetAlertsByRule,
  sortTimeSeriesAlertRows,
} from "./groupAssetAlertsByResource";

describe("groupAssetAlertsByRule", () => {
  it("groups multiple assets for the same rule into one card and sorts by severity then alphabetically", () => {
    const rows = [
      {
        key: "Tank-B:rg1",
        shapeKey: "s2",
        shapeLabel: "Tank B shape",
        groupName: "High temp",
        groupId: "rg1",
        severity: "medium risk" as const,
        resourceName: "Tank-B",
      },
      {
        key: "Tank-A:rg1",
        shapeKey: "s1",
        shapeLabel: "Tank A shape",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk" as const,
        resourceName: "Tank-A",
      },
      {
        key: "Pump-01:rg1",
        shapeKey: "s3",
        shapeLabel: "Pump shape",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk" as const,
        resourceName: "Pump-01",
      },
    ];
    const grouped = groupAssetAlertsByRule(rows);
    expect(grouped).toHaveLength(1);
    expect(grouped[0].groupName).toBe("High temp");
    expect(grouped[0].assetCount).toBe(3);
    expect(grouped[0].severity).toBe("high risk");
    // High risk assets first (sorted alphabetically), then medium risk assets
    expect(grouped[0].assets[0].resourceName).toBe("Pump-01");
    expect(grouped[0].assets[0].severity).toBe("high risk");
    expect(grouped[0].assets[1].resourceName).toBe("Tank-A");
    expect(grouped[0].assets[1].severity).toBe("high risk");
    expect(grouped[0].assets[2].resourceName).toBe("Tank-B");
    expect(grouped[0].assets[2].severity).toBe("medium risk");
  });

  it("keeps separate cards for different rules and sorts rule groups by severity then alphabetically", () => {
    const rows = [
      {
        key: "Tank-A:rg2",
        shapeKey: "s1",
        shapeLabel: "Tank A shape",
        groupName: "Low pressure",
        groupId: "rg2",
        severity: "medium risk" as const,
        resourceName: "Tank-A",
      },
      {
        key: "Tank-A:rg1",
        shapeKey: "s1",
        shapeLabel: "Tank A shape",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk" as const,
        resourceName: "Tank-A",
      },
      {
        key: "Tank-A:rg3",
        shapeKey: "s1",
        shapeLabel: "Tank A shape",
        groupName: "Corrosion",
        groupId: "rg3",
        severity: "medium risk" as const,
        resourceName: "Tank-A",
      },
    ];
    const grouped = groupAssetAlertsByRule(rows);
    expect(grouped).toHaveLength(3);
    // High risk rule first, then medium risk rules sorted alphabetically
    expect(grouped[0].groupName).toBe("High temp");
    expect(grouped[0].severity).toBe("high risk");
    expect(grouped[1].groupName).toBe("Corrosion");
    expect(grouped[1].severity).toBe("medium risk");
    expect(grouped[2].groupName).toBe("Low pressure");
    expect(grouped[2].severity).toBe("medium risk");
  });

  it("uses shape fallback when resourceName is missing", () => {
    const rows = [
      {
        key: "u:rg1",
        shapeKey: "shape-99",
        shapeLabel: "My shape",
        groupName: "Rule A",
        groupId: "rg1",
        severity: "medium risk" as const,
        resourceName: undefined,
      },
    ];
    const grouped = groupAssetAlertsByRule(rows);
    expect(grouped).toHaveLength(1);
    expect(grouped[0].assetCount).toBe(1);
    expect(grouped[0].assets[0].resourceName).toBe("My shape");
  });

  it("deduplicates duplicate asset+rule combinations", () => {
    const rows = [
      {
        key: "Tank-A:rg1",
        shapeKey: "s1",
        shapeLabel: "Tank A",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk" as const,
        resourceName: "Tank-A",
      },
      {
        key: "Tank-A:rg1",
        shapeKey: "s1",
        shapeLabel: "Tank A",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk" as const,
        resourceName: "Tank-A",
      },
    ];
    const grouped = groupAssetAlertsByRule(rows);
    expect(grouped).toHaveLength(1);
    expect(grouped[0].assetCount).toBe(1);
  });

  it("sorts rule groups by severity then alphabetically, and assets within groups the same way", () => {
    const rows = [
      {
        key: "Tank-A:rg2",
        shapeKey: "s1",
        shapeLabel: "Tank A",
        groupName: "Zebra rule",
        groupId: "rg2",
        severity: "medium risk" as const,
        resourceName: "Tank-A",
      },
      {
        key: "Tank-A:rg1",
        shapeKey: "s1",
        shapeLabel: "Tank A",
        groupName: "Apple rule",
        groupId: "rg1",
        severity: "medium risk" as const,
        resourceName: "Tank-A",
      },
    ];
    const grouped = groupAssetAlertsByRule(rows);
    expect(grouped).toHaveLength(2);
    // Both are medium risk severity, so sort by name alphabetically
    expect(grouped[0].groupName).toBe("Apple rule");
    expect(grouped[1].groupName).toBe("Zebra rule");
  });

  it("carries the rule's details to the group, from the first asset that has them", () => {
    const grouped = groupAssetAlertsByRule([
      {
        key: "A:rg1",
        shapeKey: "s1",
        shapeLabel: "A",
        groupName: "High temp",
        groupId: "rg1",
        severity: "medium risk" as const,
        resourceName: "A",
      },
      {
        key: "B:rg1",
        shapeKey: "s2",
        shapeLabel: "B",
        groupName: "High temp",
        groupId: "rg1",
        severity: "medium risk" as const,
        resourceName: "B",
        ruleDetails: { "rule:basis": "Safety limit" },
      },
      {
        key: "C:rg2",
        shapeKey: "s3",
        shapeLabel: "C",
        groupName: "Low level",
        groupId: "rg2",
        severity: "medium risk" as const,
        resourceName: "C",
      },
    ]);

    expect(grouped.find((g) => g.groupKey === "rg1")?.ruleDetails).toEqual({
      "rule:basis": "Safety limit",
    });
    expect(grouped.find((g) => g.groupKey === "rg2")).not.toHaveProperty("ruleDetails");
  });
});

describe("alert order ties", () => {
  const row = (key: string, extra: Partial<AssetAlertRow>): AssetAlertRow => ({
    key,
    shapeKey: key,
    shapeLabel: key,
    groupName: "Same name",
    groupId: key,
    severity: "high risk",
    ...extra,
  });

  it("rule groups with the same name and severity keep one order, by id", () => {
    const rows = [row("k2", { groupId: "rg-b" }), row("k1", { groupId: "rg-a" })];
    expect(groupAssetAlertsByRule(rows).map((g) => g.groupKey)).toEqual(["rg-a", "rg-b"]);
    expect(groupAssetAlertsByRule([...rows].reverse()).map((g) => g.groupKey)).toEqual([
      "rg-a",
      "rg-b",
    ]);
  });

  it("time series alerts sort by severity, series, group and id, whatever the evaluation order", () => {
    const rows = [
      row("TS-2:rg1", { resourceName: "TS-2", groupId: "rg1", severity: "medium risk" }),
      row("TS-1:rg2", { resourceName: "TS-1", groupId: "rg2" }),
      row("TS-1:rg1", { resourceName: "TS-1", groupId: "rg1" }),
      row("TS-10:rg1", { resourceName: "TS-10", groupId: "rg1" }),
    ];
    const expected = ["TS-1:rg1", "TS-1:rg2", "TS-10:rg1", "TS-2:rg1"];
    expect(sortTimeSeriesAlertRows(rows).map((r) => r.key)).toEqual(expected);
    expect(sortTimeSeriesAlertRows([...rows].reverse()).map((r) => r.key)).toEqual(expected);
  });
});
