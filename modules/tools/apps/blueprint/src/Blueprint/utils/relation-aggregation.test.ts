import { describe, expect, it } from "vitest";
import { computeRelationAggregation } from "./relation-aggregation";
import type { DmsInstance } from "./relation-query";

function createInstance(externalId: string, properties: Record<string, unknown>): DmsInstance {
  return {
    space: "test_space",
    externalId,
    version: 1,
    properties,
  };
}

describe("computeRelationAggregation", () => {
  describe("COUNT aggregation", () => {
    it("should count matching instances", () => {
      const instances = [
        createInstance("inst1", { status: "Open" }),
        createInstance("inst2", { status: "Closed" }),
        createInstance("inst3", { status: "Open" }),
      ];
      const result = computeRelationAggregation(instances, { function: "COUNT" }, "workorder");

      expect(result.values.workorder_count).toBe(3);
      expect(result.errors).toBeUndefined();
    });

    it("should return 0 for empty set", () => {
      const instances: DmsInstance[] = [];
      const result = computeRelationAggregation(instances, { function: "COUNT" }, "workorder");

      expect(result.values.workorder_count).toBe(0);
      expect(result.errors).toBeUndefined();
    });

    it("should count filtered instances", () => {
      const instances = [
        createInstance("inst1", { status: "Open" }),
        createInstance("inst2", { status: "Closed" }),
        createInstance("inst3", { status: "Open" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "COUNT", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_count).toBe(2);
    });
  });

  describe("ANY aggregation", () => {
    it("should return true if any instance exists", () => {
      const instances = [createInstance("inst1", { status: "Open" })];
      const result = computeRelationAggregation(instances, { function: "ANY" }, "workorder");

      expect(result.values.workorder_any).toBe(true);
    });

    it("should return false for empty set", () => {
      const instances: DmsInstance[] = [];
      const result = computeRelationAggregation(instances, { function: "ANY" }, "workorder");

      expect(result.values.workorder_any).toBe(false);
    });

    it("should return true if any instance matches condition", () => {
      const instances = [
        createInstance("inst1", { status: "Open" }),
        createInstance("inst2", { status: "Closed" }),
        createInstance("inst3", { status: "Closed" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "ANY", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_any).toBe(true);
    });

    it("matches filter when relation property casing differs from instance", () => {
      const instances = [
        createInstance("inst1", { Status: "CAN" }),
        createInstance("inst2", { Status: "CLOSE" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "ANY", condition: 'status == "CAN"' },
        "activities"
      );

      expect(result.values.activities_any).toBe(true);
    });

    it("should return false if no instances match condition", () => {
      const instances = [
        createInstance("inst1", { status: "Closed" }),
        createInstance("inst2", { status: "Closed" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "ANY", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_any).toBe(false);
    });
  });

  describe("NONE aggregation", () => {
    it("returns false when some instances match the filter", () => {
      const instances = [
        createInstance("inst1", { status: "COMP" }),
        createInstance("inst2", { status: "OPEN" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "NONE", condition: 'status == "COMP"' },
        "activities"
      );

      expect(result.values.activities_none).toBe(false);
    });

    it("returns true when no instances match the filter", () => {
      const instances = [
        createInstance("inst1", { status: "OPEN" }),
        createInstance("inst2", { status: "CLOSE" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "NONE", condition: 'status == "COMP"' },
        "activities"
      );

      expect(result.values.activities_none).toBe(true);
    });

    it("returns true for empty instances", () => {
      const instances: DmsInstance[] = [];
      const result = computeRelationAggregation(
        instances,
        { function: "NONE", condition: 'status == "COMP"' },
        "activities"
      );

      expect(result.values.activities_none).toBe(true);
    });
  });

  describe("ALL aggregation", () => {
    it("should return true if all instances match condition", () => {
      const instances = [
        createInstance("inst1", { status: "Open" }),
        createInstance("inst2", { status: "Open" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "ALL", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_all).toBe(true);
    });

    it("should return false if not all instances match condition", () => {
      const instances = [
        createInstance("inst1", { status: "Open" }),
        createInstance("inst2", { status: "Closed" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "ALL", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_all).toBe(false);
    });

    it("should return true (vacuous truth) for empty set", () => {
      const instances: DmsInstance[] = [];
      const result = computeRelationAggregation(
        instances,
        { function: "ALL", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_all).toBe(true);
    });
  });

  describe("MIN aggregation", () => {
    it("should return minimum numeric value", () => {
      const instances = [
        createInstance("inst1", { priority: 10 }),
        createInstance("inst2", { priority: 5 }),
        createInstance("inst3", { priority: 20 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MIN", property: "priority" },
        "workorder"
      );

      expect(result.values.workorder_min).toBe(5);
    });

    it("should skip null/undefined values", () => {
      const instances = [
        createInstance("inst1", { priority: 10 }),
        createInstance("inst2", { priority: null }),
        createInstance("inst3", { priority: 5 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MIN", property: "priority" },
        "workorder"
      );

      expect(result.values.workorder_min).toBe(5);
    });

    it("should return NaN when no numeric values found", () => {
      const instances = [
        createInstance("inst1", { priority: "N/A" }),
        createInstance("inst2", { priority: "Unknown" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MIN", property: "priority" },
        "workorder"
      );

      expect(Number.isNaN(result.values.workorder_min as number)).toBe(true);
      expect(result.errors).toBeDefined();
    });

    it("should error when property not specified", () => {
      const instances = [createInstance("inst1", { priority: 10 })];
      const result = computeRelationAggregation(
        instances,
        { function: "MIN" }, // No property
        "workorder"
      );

      expect(result.errors).toBeDefined();
      expect(result.errors?.[0]).toContain("requires a property");
    });

    it("returns NaN for MAX when property is missing on instances", () => {
      const instances = [createInstance("inst1", { priority: "N/A" })];
      const result = computeRelationAggregation(
        instances,
        { function: "MAX", property: "priority" },
        "workorder"
      );

      expect(Number.isNaN(result.values.workorder_max as number)).toBe(true);
      expect(result.errors?.[0]).toContain("non-numeric");
    });
  });

  describe("MAX aggregation", () => {
    it("should return maximum numeric value", () => {
      const instances = [
        createInstance("inst1", { priority: 10 }),
        createInstance("inst2", { priority: 5 }),
        createInstance("inst3", { priority: 20 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MAX", property: "priority" },
        "workorder"
      );

      expect(result.values.workorder_max).toBe(20);
    });

    it("should skip null/undefined values", () => {
      const instances = [
        createInstance("inst1", { priority: 10 }),
        createInstance("inst2", { priority: null }),
        createInstance("inst3", { priority: 5 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MAX", property: "priority" },
        "workorder"
      );

      expect(result.values.workorder_max).toBe(10);
    });

    it("should handle string numbers as numeric", () => {
      const instances = [
        createInstance("inst1", { priority: "10" }),
        createInstance("inst2", { priority: "20" }),
        createInstance("inst3", { priority: "5" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MAX", property: "priority" },
        "workorder"
      );

      expect(result.values.workorder_max).toBe(20);
    });
  });

  describe("Filters with aggregation", () => {
    it("should apply condition filter before aggregation", () => {
      const instances = [
        createInstance("inst1", { status: "Open", priority: 1 }),
        createInstance("inst2", { status: "Closed", priority: 2 }),
        createInstance("inst3", { status: "Open", priority: 3 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "COUNT", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_count).toBe(2);
    });

    it("should count only filtered instances in COUNT", () => {
      const instances = [
        createInstance("inst1", { status: "Open" }),
        createInstance("inst2", { status: "Closed" }),
        createInstance("inst3", { status: "Open" }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "COUNT", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_count).toBe(2);
    });

    it("should compute MIN/MAX on filtered set", () => {
      const instances = [
        createInstance("inst1", { status: "Open", priority: 1 }),
        createInstance("inst2", { status: "Closed", priority: 99 }),
        createInstance("inst3", { status: "Open", priority: 5 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MIN", property: "priority", condition: "status == 'Open'" },
        "workorder"
      );

      expect(result.values.workorder_min).toBe(1);
    });
  });

  describe("Edge cases", () => {
    it("should handle missing properties gracefully", () => {
      const instances = [
        createInstance("inst1", { name: "Test" }), // Missing priority
        createInstance("inst2", { priority: 10 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "MIN", property: "priority" },
        "workorder"
      );

      expect(result.values.workorder_min).toBe(10);
    });

    it("should use context key name in output", () => {
      const instances = [createInstance("inst1", { status: "Open" })];
      const result = computeRelationAggregation(instances, { function: "COUNT" }, "customkey");

      expect(result.values.customkey_count).toBe(1);
    });

    it("should handle complex filter expressions", () => {
      const instances = [
        createInstance("inst1", { status: "Open", priority: 1 }),
        createInstance("inst2", { status: "Closed", priority: 2 }),
        createInstance("inst3", { status: "Open", priority: 3 }),
      ];
      const result = computeRelationAggregation(
        instances,
        { function: "COUNT", condition: "status == 'Open' and priority > 2" },
        "workorder"
      );

      expect(result.values.workorder_count).toBe(1);
    });
  });
});
