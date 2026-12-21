import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/test-utils/genericDmFixtures";
import { describe, expect, it } from "vitest";
import type { BlueprintDefinition } from "../typings";
import { handleCreateRuleGroup } from "./blueprintToolHandlers";

const blueprint = (): BlueprintDefinition =>
  ({
    name: "Test BP",
    ruleGroups: [{ id: "g1", name: "Risk Group", rules: [] }],
    ruleBundles: [],
    shapeRuleGroups: {},
    ornateShapes: [
      { attrs: { id: "chip-1", coreTimeseriesExternalId: "ts-1" } },
      { attrs: { id: "box-1", coreAssetExternalId: "pump-1" } },
      { attrs: { id: "free-rect" } },
    ],
  }) as unknown as BlueprintDefinition;

type Spec = { preview?: Record<string, unknown>; pendingAction?: Record<string, unknown> };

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

describe("create_rule_group scope", () => {
  it("carries specific scope on create_rule_group and drops empty specific target", () => {
    const scoped = handleCreateRuleGroup(
      {
        name: "Scoped",
        rules: [relationRule],
        assignTarget: "specific",
        assignResourceExternalIds: ["pump-1"],
      },
      blueprint()
    );
    expect((scoped.data?.[0] as Spec).pendingAction).toMatchObject({
      assignTarget: "specific",
      assignResourceExternalIds: ["pump-1"],
    });

    const dropped = handleCreateRuleGroup(
      { name: "Scoped", rules: [relationRule], assignTarget: "specific" },
      blueprint()
    );
    expect((dropped.data?.[0] as Spec).pendingAction).not.toHaveProperty("assignTarget");
  });
});
