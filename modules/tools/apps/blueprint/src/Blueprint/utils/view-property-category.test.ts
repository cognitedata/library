import { describe, expect, it } from "vitest";

import {
  categorizeViewProperty,
  isRelationPropertyCategory,
  isRuleConfigurableRelationCategory,
  isRuleSelectableViewProperty,
} from "./view-property-category";

describe("view-property-category", () => {
  it("categorizes direct and reverse direct relations", () => {
    expect(
      categorizeViewProperty({
        type: { type: "direct", source: { space: "s", externalId: "v", version: "v1" } },
      })
    ).toBe("direct_relation");
    expect(
      categorizeViewProperty({
        connectionType: "multi_reverse_direct_relation",
        through: { source: { space: "s", externalId: "v", version: "v1" }, identifier: "assets" },
      })
    ).toBe("reverse_direct");
    expect(categorizeViewProperty({ type: { type: "text" } })).toBe("scalar");
  });

  it("categorizes edge connections (e.g. EnterpriseAsset.permits)", () => {
    expect(
      categorizeViewProperty({
        connectionType: "multi_edge_connection",
        type: { space: "sp_enterprise_views", externalId: "EnterpriseAsset.permits" },
        source: {
          type: "view",
          space: "sp_enterprise_read_only",
          externalId: "Permit",
          version: "v1",
        },
        direction: "inwards",
        name: "Permit",
      })
    ).toBe("edge_relation");
    expect(
      categorizeViewProperty({
        connectionType: "single_edge_connection",
        type: { space: "types", externalId: "flows-to" },
        source: { type: "view", space: "s", externalId: "Valve", version: "v1" },
        direction: "outwards",
      })
    ).toBe("edge_relation");
  });

  it("isRelationPropertyCategory flags relation categories only", () => {
    expect(isRelationPropertyCategory("direct_relation")).toBe(true);
    expect(isRelationPropertyCategory("reverse_direct")).toBe(true);
    expect(isRelationPropertyCategory("edge_relation")).toBe(true);
    expect(isRelationPropertyCategory("scalar")).toBe(false);
    expect(isRelationPropertyCategory("unknown")).toBe(false);
  });

  it("isRuleSelectableViewProperty hides edge relations from rule pickers", () => {
    expect(isRuleSelectableViewProperty("scalar")).toBe(true);
    expect(isRuleSelectableViewProperty("direct_relation")).toBe(true);
    expect(isRuleSelectableViewProperty("reverse_direct")).toBe(true);
    expect(isRuleSelectableViewProperty("edge_relation")).toBe(false);
    expect(isRuleSelectableViewProperty("unknown")).toBe(true);
  });

  it("isRuleConfigurableRelationCategory excludes edge relations", () => {
    expect(isRuleConfigurableRelationCategory("direct_relation")).toBe(true);
    expect(isRuleConfigurableRelationCategory("reverse_direct")).toBe(true);
    expect(isRuleConfigurableRelationCategory("edge_relation")).toBe(false);
    expect(isRuleConfigurableRelationCategory("scalar")).toBe(false);
  });
});
