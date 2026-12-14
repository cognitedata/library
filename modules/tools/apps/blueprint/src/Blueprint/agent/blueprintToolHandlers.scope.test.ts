import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import { describe, expect, it } from "vitest";
import type { BlueprintDefinition } from "../typings";
import { handleAssignRuleGroup, handleCreateRuleGroup } from "./blueprintToolHandlers";

function blueprint(): BlueprintDefinition {
  return {
    name: "Test BP",
    ruleGroups: [{ id: "g1", name: "Risk Group", rules: [] }],
    ruleBundles: [],
    shapeRuleGroups: {},
    ornateShapes: [
      { attrs: { id: "chip-1", coreTimeseriesExternalId: "ts-1" } },
      // A time series link wins over the asset the chip also carries, as in scope.
      { attrs: { id: "chip-2", coreTimeseriesExternalId: "ts-2", coreAssetExternalId: "pump-1" } },
      { attrs: { id: "box-1", coreAssetExternalId: "pump-1" } },
      { attrs: { id: "free-rect" } },
    ],
  } as unknown as BlueprintDefinition;
}

type Spec = {
  preview?: Record<string, unknown>;
  pendingAction?: Record<string, unknown>;
};

const relationRule = {
  expression: "workOrders_any == true",
  fill: "#ef4444",
  propertyBinding: {
    property: "workOrders",
    space: TEST_RELATION_SPACE,
    view: "WorkOrder",
    version: "v1",
    extractor: "METADATA",
  },
  relationView: TEST_WORK_ORDER_VIEW,
  relationLinkProperty: "asset",
};

describe("assign_rule_group_to_shapes with specific resources", () => {
  it("previews the shapes linked to the named resources and carries them to the action", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "specific", resourceExternalIds: ["pump-1", "ts-1"] },
      blueprint()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as Spec;
    expect(spec.preview).toMatchObject({
      target: "specific",
      total: 2,
      assetLinked: 1,
      timeseriesLinked: 1,
      resourceExternalIds: ["pump-1", "ts-1"],
    });
    expect(spec.pendingAction).toMatchObject({
      kind: "assignRuleGroup",
      ruleGroupId: "g1",
      target: "specific",
      resourceExternalIds: ["pump-1", "ts-1"],
    });
  });

  it("refuses a specific target without resources (no tags would mean all)", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "specific", resourceExternalIds: [] },
      blueprint()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("resourceExternalIds");
  });

  it("keeps the all targets as they were", () => {
    const result = handleAssignRuleGroup(
      { ruleGroupName: "Risk Group", target: "all" },
      blueprint()
    );
    const spec = result.data?.[0] as Spec;
    expect(spec.preview).toMatchObject({ target: "all", total: 4 });
    expect(spec.pendingAction).not.toHaveProperty("resourceExternalIds");
  });
});

describe("create_rule_group with a specific scope", () => {
  it("carries the resources to the preview and the pending action", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Scoped",
        rules: [relationRule],
        assignTarget: "specific",
        assignResourceExternalIds: ["pump-1"],
      },
      blueprint()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as Spec;
    expect(spec.preview).toMatchObject({
      assignTarget: "specific",
      assignResourceExternalIds: ["pump-1"],
    });
    expect(spec.pendingAction).toMatchObject({
      assignTarget: "specific",
      assignResourceExternalIds: ["pump-1"],
    });
  });

  it("drops a specific target that names no resources, leaving the choice to the user", () => {
    const result = handleCreateRuleGroup(
      { name: "Scoped", rules: [relationRule], assignTarget: "specific" },
      blueprint()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as Spec;
    expect(spec.preview?.assignTarget).toBeUndefined();
    expect(spec.pendingAction).not.toHaveProperty("assignTarget");
  });
});
