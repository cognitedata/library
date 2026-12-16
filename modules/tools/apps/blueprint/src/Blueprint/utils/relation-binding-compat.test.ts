import type { PropertyBinding } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";

describe("PropertyBinding backwards compatibility", () => {
  describe("Scalar bindings (existing format)", () => {
    it("should serialize scalar binding without relation fields", () => {
      const binding: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "name",
        extractor: "METADATA",
        subExtractor: "status",
      };

      const json = JSON.stringify(binding);
      const parsed = JSON.parse(json) as PropertyBinding;

      expect(parsed.space).toBe("asset_space");
      expect(parsed.view).toBe("Asset");
      expect(parsed.property).toBe("name");
      expect(parsed.extractor).toBe("METADATA");
      expect(parsed.relationType).toBeUndefined();
      expect(parsed.relationView).toBeUndefined();
    });

    it("should deserialize old binding (no relation fields)", () => {
      const oldJson = JSON.stringify({
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "status",
        extractor: "CURRENT_VALUE",
      });

      const binding = JSON.parse(oldJson) as PropertyBinding;

      expect(binding.space).toBe("asset_space");
      expect(binding.view).toBe("Asset");
      expect(binding.property).toBe("status");
      expect(binding.relationType).toBeUndefined();
    });
  });

  describe("Relation bindings (new format)", () => {
    it("should serialize binding WITH relation fields", () => {
      const binding: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "workOrders",
        extractor: "METADATA",
        relationType: "reverse_direct",
        relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
        relationLinkProperty: "asset",
        relationFilterBindings: [],
      };

      const json = JSON.stringify(binding);
      const parsed = JSON.parse(json) as PropertyBinding;

      expect(parsed.relationType).toBe("reverse_direct");
      expect(parsed.relationView?.externalId).toBe("WorkOrder");
      expect(parsed.relationLinkProperty).toBe("asset");
      expect(parsed.relationFilterBindings).toEqual([]);
    });

    it("should deserialize new binding with relation fields", () => {
      const relationJson = JSON.stringify({
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "workOrders",
        extractor: "METADATA",
        relationType: "reverse_direct",
        relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
        relationLinkProperty: "asset",
        relationFilterBindings: [
          {
            space: "work_space",
            view: "WorkOrder",
            version: "1",
            property: "status",
            extractor: "METADATA",
          },
        ],
      });

      const binding = JSON.parse(relationJson) as PropertyBinding;

      expect(binding.relationType).toBe("reverse_direct");
      expect(binding.relationView?.space).toBe("work_space");
      expect(binding.relationFilterBindings).toHaveLength(1);
    });
  });

  describe("Round-trip serialization", () => {
    it("should round-trip scalar binding unchanged", () => {
      const original: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "name",
        extractor: "CURRENT_VALUE",
      };

      const json = JSON.stringify(original);
      const restored = JSON.parse(json) as PropertyBinding;

      expect(restored).toEqual(original);
    });

    it("should round-trip relation binding unchanged", () => {
      const original: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "workOrders",
        extractor: "METADATA",
        relationType: "reverse_direct",
        relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
        relationLinkProperty: "asset",
        relationFilterBindings: [
          {
            space: "work_space",
            view: "WorkOrder",
            version: "1",
            property: "status",
            extractor: "METADATA",
          },
        ],
      };

      const json = JSON.stringify(original);
      const restored = JSON.parse(json) as PropertyBinding;

      expect(restored).toEqual(original);
    });

    it("should handle partial relation binding (some optional fields missing)", () => {
      const partial: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "workOrders",
        extractor: "METADATA",
        relationType: "reverse_direct",
        relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
        relationLinkProperty: "asset",
        // relationFilterBindings intentionally omitted (optional)
      };

      const json = JSON.stringify(partial);
      const restored = JSON.parse(json) as PropertyBinding;

      expect(restored.relationType).toBe("reverse_direct");
      expect(restored.relationView).toBeDefined();
      expect(restored.relationFilterBindings).toBeUndefined();
    });
  });

  describe("Type compatibility", () => {
    it("scalar binding can be assigned to PropertyBinding", () => {
      const scalar: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "status",
        extractor: "METADATA",
      };

      expect(scalar.relationType).toBeUndefined();
      expect(scalar.relationView).toBeUndefined();
    });

    it("relation binding can be assigned to PropertyBinding", () => {
      const relation: PropertyBinding = {
        space: "asset_space",
        view: "Asset",
        version: "1",
        property: "workOrders",
        extractor: "METADATA",
        relationType: "reverse_direct",
        relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
        relationLinkProperty: "asset",
      };

      expect(relation.relationType).toBe("reverse_direct");
    });

    it("can distinguish relation from scalar at runtime", () => {
      const bindings: PropertyBinding[] = [
        {
          space: "asset_space",
          view: "Asset",
          version: "1",
          property: "status",
          extractor: "METADATA",
        },
        {
          space: "asset_space",
          view: "Asset",
          version: "1",
          property: "workOrders",
          extractor: "METADATA",
          relationType: "reverse_direct",
          relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
          relationLinkProperty: "asset",
        },
      ];

      const isRelation = (b: PropertyBinding) =>
        b.relationType === "reverse_direct" && !!b.relationView && !!b.relationLinkProperty;

      expect(isRelation(bindings[0]!)).toBe(false);
      expect(isRelation(bindings[1]!)).toBe(true);
    });
  });

  describe("Migration scenarios", () => {
    it("old blueprint without relation bindings should load identically", () => {
      const oldBlueprintJson = JSON.stringify({
        ruleGroups: [
          {
            id: "group1",
            name: "Test Group",
            rules: [
              {
                id: "rule1",
                expression: "status == 'Open'",
                output: { fill: "red" },
                propertyBinding: [
                  {
                    space: "asset_space",
                    view: "Asset",
                    version: "1",
                    property: "status",
                    extractor: "METADATA",
                  },
                ],
              },
            ],
          },
        ],
      });

      const loaded = JSON.parse(oldBlueprintJson) as any;
      const binding = loaded.ruleGroups[0].rules[0].propertyBinding[0] as PropertyBinding;

      expect(binding.relationType).toBeUndefined();
      expect(binding.relationView).toBeUndefined();
      // Scalar-only binding should work as before
      expect(binding.property).toBe("status");
    });

    it("new blueprint with relation bindings should work alongside scalar bindings", () => {
      const mixedBlueprintJson = JSON.stringify({
        ruleGroups: [
          {
            id: "group1",
            name: "Test Group",
            rules: [
              {
                id: "rule1",
                expression: "status == 'Open'",
                output: { fill: "orange" },
                propertyBinding: [
                  {
                    space: "asset_space",
                    view: "Asset",
                    version: "1",
                    property: "status",
                    extractor: "METADATA",
                  },
                ],
              },
              {
                id: "rule2",
                expression: "workorder_count > 0",
                output: { fill: "red" },
                propertyBinding: [
                  {
                    space: "asset_space",
                    view: "Asset",
                    version: "1",
                    property: "workOrders",
                    extractor: "METADATA",
                    relationType: "reverse_direct",
                    relationView: { space: "work_space", externalId: "WorkOrder", version: "1" },
                    relationLinkProperty: "asset",
                  },
                ],
              },
            ],
          },
        ],
      });

      const loaded = JSON.parse(mixedBlueprintJson) as any;
      const scalarBinding = loaded.ruleGroups[0].rules[0].propertyBinding[0] as PropertyBinding;
      const relationBinding = loaded.ruleGroups[0].rules[1].propertyBinding[0] as PropertyBinding;

      expect(scalarBinding.relationType).toBeUndefined();
      expect(relationBinding.relationType).toBe("reverse_direct");
    });
  });
});
