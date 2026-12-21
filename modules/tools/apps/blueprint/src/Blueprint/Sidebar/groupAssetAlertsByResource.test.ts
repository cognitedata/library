import { describe, expect, it } from "vitest";
import { groupAssetAlertsByRule, sortTimeSeriesAlertRows } from "./groupAssetAlertsByResource";

describe("groupAssetAlertsByRule", () => {
  it("groups assets per rule and sorts by severity then alphabetically", () => {
    const grouped = groupAssetAlertsByRule([
      {
        key: "B:rg1",
        shapeKey: "s2",
        shapeLabel: "B",
        groupName: "High temp",
        groupId: "rg1",
        severity: "medium risk",
        resourceName: "Tank-B",
      },
      {
        key: "A:rg1",
        shapeKey: "s1",
        shapeLabel: "A",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk",
        resourceName: "Tank-A",
      },
      {
        key: "P:rg1",
        shapeKey: "s3",
        shapeLabel: "P",
        groupName: "High temp",
        groupId: "rg1",
        severity: "high risk",
        resourceName: "Pump-01",
      },
      {
        key: "A:rg2",
        shapeKey: "s1",
        shapeLabel: "A",
        groupName: "Low pressure",
        groupId: "rg2",
        severity: "medium risk",
        resourceName: "Tank-A",
      },
    ]);
    expect(grouped.map((g) => g.groupName)).toEqual(["High temp", "Low pressure"]);
    expect(grouped[0]?.assets.map((a) => a.resourceName)).toEqual(["Pump-01", "Tank-A", "Tank-B"]);
  });

  it("sortTimeSeriesAlertRows orders by severity then resource name", () => {
    const sorted = sortTimeSeriesAlertRows([
      {
        key: "2",
        shapeKey: "s2",
        shapeLabel: "s2",
        groupName: "G",
        groupId: "g",
        severity: "medium risk",
        resourceName: "TI-200",
      },
      {
        key: "1",
        shapeKey: "s1",
        shapeLabel: "s1",
        groupName: "G",
        groupId: "g",
        severity: "high risk",
        resourceName: "TI-100",
      },
    ]);
    expect(sorted.map((r) => r.resourceName)).toEqual(["TI-100", "TI-200"]);
  });
});
