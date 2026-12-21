import { describe, expect, it } from "vitest";
import { computeRelationAggregation } from "./relation-aggregation";
import type { DmsInstance } from "./relation-query";

const inst = (externalId: string, properties: Record<string, unknown>): DmsInstance => ({
  space: "test_space",
  externalId,
  version: 1,
  properties,
});

describe("computeRelationAggregation", () => {
  it("computes COUNT with and without filter conditions", () => {
    const instances = [
      inst("1", { status: "Open" }),
      inst("2", { status: "Closed" }),
      inst("3", { status: "Open" }),
    ];
    expect(
      computeRelationAggregation(instances, { function: "COUNT" }, "workorder").values
        .workorder_count
    ).toBe(3);
    expect(
      computeRelationAggregation(
        instances,
        { function: "COUNT", condition: "status == 'Open'" },
        "workorder"
      ).values.workorder_count
    ).toBe(2);
    expect(
      computeRelationAggregation([], { function: "COUNT" }, "workorder").values.workorder_count
    ).toBe(0);
  });

  it("computes ANY and NONE with case-insensitive property matching", () => {
    const instances = [inst("1", { Status: "CAN" }), inst("2", { Status: "CLOSE" })];
    expect(
      computeRelationAggregation(
        instances,
        { function: "ANY", condition: 'status == "CAN"' },
        "activities"
      ).values.activities_any
    ).toBe(true);
    expect(
      computeRelationAggregation(
        instances,
        { function: "ANY", condition: 'status == "OPEN"' },
        "activities"
      ).values.activities_any
    ).toBe(false);
    expect(
      computeRelationAggregation(
        instances,
        { function: "NONE", condition: 'status == "CAN"' },
        "activities"
      ).values.activities_none
    ).toBe(false);
    expect(
      computeRelationAggregation([], { function: "ANY" }, "workorder").values.workorder_any
    ).toBe(false);
  });
});
