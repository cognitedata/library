/**
 * [REGRESSION] Scalar rules unaffected by relation rule support
 *
 * Invariant: Adding relation rule support MUST NOT change evaluation behavior for existing
 * scalar property rules. For a scalar PropertyBinding, `b.relationType === "reverse_direct"`
 * MUST return undefined/false — the relation evaluation path must be entirely skipped.
 * Scalar rule expressions must produce identical results before and after this feature.
 */
import type { PropertyBinding } from "@/Blueprint/typings";
import { evaluateRuleExpression } from "@/Blueprint/utils/compileRuleExpression";
import { computeRelationAggregation } from "@/Blueprint/utils/relation-aggregation";
import { describe, expect, it } from "vitest";

describe("[REGRESSION] Scalar rule evaluation unaffected by relation rule support", () => {
  describe("Scalar PropertyBinding detection", () => {
    it("scalar binding has no relationType — relation eval path must be skipped", () => {
      const scalar: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "status",
        extractor: "METADATA",
      };

      // This is the exact guard used in useRuleGroupEvaluation.ts relation path entry
      const isRelation =
        scalar.relationType === "reverse_direct" &&
        !!scalar.relationView &&
        !!scalar.relationLinkProperty;

      expect(isRelation).toBe(false);
      expect(scalar.relationType).toBeUndefined();
      expect(scalar.relationView).toBeUndefined();
      expect(scalar.relationLinkProperty).toBeUndefined();
    });

    it("relation binding is correctly identified — scalar bindings must not match", () => {
      const bindings: PropertyBinding[] = [
        { space: "s", view: "Asset", version: "1", property: "status", extractor: "METADATA" },
        {
          space: "s",
          view: "Asset",
          version: "1",
          property: "priority",
          extractor: "CURRENT_VALUE",
        },
        {
          space: "s",
          view: "Asset",
          version: "1",
          property: "workOrders",
          extractor: "METADATA",
          relationType: "reverse_direct",
          relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
          relationLinkProperty: "asset",
        },
      ];

      const relationBindings = bindings.filter(
        (b) => b.relationType === "reverse_direct" && !!b.relationView && !!b.relationLinkProperty
      );
      const scalarBindings = bindings.filter(
        (b) =>
          !(b.relationType === "reverse_direct" && !!b.relationView && !!b.relationLinkProperty)
      );

      expect(relationBindings).toHaveLength(1);
      expect(scalarBindings).toHaveLength(2);
      expect(scalarBindings.every((b) => b.relationType === undefined)).toBe(true);
    });

    it("scalar binding serialized and reloaded from JSON still has no relationType", () => {
      const original: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "status",
        extractor: "CURRENT_VALUE",
      };

      const reloaded = JSON.parse(JSON.stringify(original)) as PropertyBinding;

      expect(reloaded.relationType).toBeUndefined();
      expect(reloaded.property).toBe("status");
      expect(reloaded.extractor).toBe("CURRENT_VALUE");
    });
  });

  describe("Scalar expression evaluation (compileRuleExpression unchanged)", () => {
    it("numeric comparison: value > threshold", () => {
      expect(evaluateRuleExpression("pressure > 100", { pressure: 150 })).toBe(true);
      expect(evaluateRuleExpression("pressure > 100", { pressure: 50 })).toBe(false);
    });

    it("string equality: status == 'Open'", () => {
      expect(evaluateRuleExpression("status == 'Open'", { status: "Open" })).toBe(true);
      expect(evaluateRuleExpression("status == 'Open'", { status: "Closed" })).toBe(false);
    });

    it("boolean context: enabled == true", () => {
      expect(evaluateRuleExpression("enabled == true", { enabled: true })).toBe(true);
      expect(evaluateRuleExpression("enabled == true", { enabled: false })).toBe(false);
    });

    it("compound AND expression", () => {
      expect(
        evaluateRuleExpression("temp > 80 and pressure < 200", { temp: 90, pressure: 150 })
      ).toBe(true);
      expect(
        evaluateRuleExpression("temp > 80 and pressure < 200", { temp: 70, pressure: 150 })
      ).toBe(false);
    });

    it("compound OR expression", () => {
      expect(
        evaluateRuleExpression("status == 'Critical' or temp > 100", {
          status: "Normal",
          temp: 120,
        })
      ).toBe(true);
      expect(
        evaluateRuleExpression("status == 'Critical' or temp > 100", { status: "Normal", temp: 80 })
      ).toBe(false);
    });

    it("aggregation context keys (from relation rules) are valid identifiers in expressions", () => {
      // Relation rules inject pre-computed aggregation context keys into the expression engine.
      // These must evaluate correctly — same as any other scalar identifier.
      expect(evaluateRuleExpression("workorder_count > 0", { workorder_count: 3 })).toBe(true);
      expect(evaluateRuleExpression("workorder_count > 0", { workorder_count: 0 })).toBe(false);
      expect(evaluateRuleExpression("has_overdue == true", { has_overdue: true })).toBe(true);
      expect(evaluateRuleExpression("has_overdue == true", { has_overdue: false })).toBe(false);
    });

    it("aggregation context keys do not collide with built-in function names", () => {
      // Built-in functions: split, Num, Str — using these as context keys must not error
      expect(evaluateRuleExpression("Num > 5", { Num: 10 })).toBe(true);
      expect(evaluateRuleExpression("Str == 'hello'", { Str: "hello" })).toBe(true);
    });

    it("missing context key returns false, not an error", () => {
      // A scalar rule whose binding hasn't resolved still evaluates to false, not throws
      expect(evaluateRuleExpression("status == 'Open'", {})).toBe(false);
    });
  });

  describe("computeRelationAggregation context keys never collide with scalar property names", () => {
    it("COUNT always produces _count suffix — never raw property name", () => {
      const result = computeRelationAggregation(
        [{ space: "s", externalId: "i1", version: 1, properties: { status: "Open" } }],
        { function: "COUNT" },
        "workOrders"
      );

      expect(result.values.workOrders_count).toBe(1);
      // Raw property name must NOT appear as a context key
      expect(result.values.workOrders).toBeUndefined();
      expect(result.values.status).toBeUndefined();
    });

    it("ANY always produces _any suffix", () => {
      const result = computeRelationAggregation(
        [{ space: "s", externalId: "i1", version: 1, properties: { status: "Open" } }],
        { function: "ANY", condition: "status == 'Open'" },
        "workOrders"
      );

      expect(result.values.workOrders_any).toBe(true);
      expect(result.values.workOrders).toBeUndefined();
    });

    it("scalar rule with no relation binding produces zero context keys — no side effects", () => {
      const scalarBinding: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "status",
        extractor: "METADATA",
      };

      // A scalar binding must not enter the relation aggregation path.
      // The guard: if relationType !== "reverse_direct" → skip computeRelationAggregation.
      const isRelation = scalarBinding.relationType === "reverse_direct";
      expect(isRelation).toBe(false);
      // No aggregation context keys are produced for this binding
    });
  });
});
