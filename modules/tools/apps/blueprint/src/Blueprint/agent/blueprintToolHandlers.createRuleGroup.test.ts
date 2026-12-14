import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import { describe, expect, it } from "vitest";
import type { BlueprintDefinition } from "../typings";
import { handleCreateRuleGroup, verbatimBindingCatalogLines } from "./blueprintToolHandlers";

function emptyBlueprint(): BlueprintDefinition {
  return {
    name: "Test BP",
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
    ornateShapes: [],
  } as unknown as BlueprintDefinition;
}

describe("handleCreateRuleGroup relation support", () => {
  it("accepts relation rules without scalar space/view/version/extractor on propertyBinding", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Open work orders",
        rules: [
          {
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
          },
        ],
      },
      emptyBlueprint()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      preview?: { rows?: Array<Record<string, unknown>> };
      pendingAction?: { rules?: Array<Record<string, unknown>> };
    };
    const row = spec.preview?.rows?.[0];
    expect(row?.relationLinkProperty).toBe("asset");
    expect(row?.relationView).toEqual(TEST_WORK_ORDER_VIEW);
    const pendingRule = spec.pendingAction?.rules?.[0];
    expect(pendingRule?.relationLinkProperty).toBe("asset");
    expect(pendingRule?.relationFilterCondition).toBeUndefined();
  });

  it("round-trips relationFilterCondition through preview spec", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Overdue work orders",
        rules: [
          {
            expression: "workOrders_any == true",
            fill: "#ef4444",
            propertyBinding: { property: "workOrders", extractor: "METADATA" },
            relationView: TEST_WORK_ORDER_VIEW,
            relationLinkProperty: "asset",
            relationFilterCondition: 'status == "Overdue"',
          },
        ],
      },
      emptyBlueprint()
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      preview?: { rows?: Array<Record<string, unknown>> };
      pendingAction?: { rules?: Array<Record<string, unknown>> };
    };
    expect(spec.preview?.rows?.[0]?.relationFilterCondition).toBe('status == "Overdue"');
    expect(spec.pendingAction?.rules?.[0]?.relationFilterCondition).toBe('status == "Overdue"');
  });

  it("still rejects scalar rules missing required propertyBinding fields", () => {
    const result = handleCreateRuleGroup(
      {
        name: "Scalar rule",
        rules: [
          {
            expression: "criticalRisk > 5",
            fill: "#ef4444",
            propertyBinding: {
              property: "criticalRisk",
              space: TEST_RELATION_SPACE,
              view: "PlantAsset",
              version: "v1",
            },
          },
        ],
      },
      emptyBlueprint()
    );
    expect(result.ok).toBe(false);
    expect(result.text).toMatch(/extractor/);
  });
});

describe("verbatimBindingCatalogLines relation bindings", () => {
  it("appends relation view and link property for reverse_direct bindings", () => {
    const blueprint = {
      name: "BP",
      ruleGroups: [
        {
          id: "g1",
          name: "WO rule",
          rules: [
            {
              id: "r1",
              type: "single",
              expression: "workOrders_count > 0",
              output: { fill: "#ef4444" },
              propertyBinding: [
                {
                  space: TEST_RELATION_SPACE,
                  view: "PlantAsset",
                  version: "v1",
                  property: "workOrders",
                  extractor: "METADATA",
                  relationType: "reverse_direct",
                  relationView: TEST_WORK_ORDER_VIEW,
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      ruleBundles: [],
      shapeRuleGroups: {},
      ornateShapes: [],
    } as unknown as BlueprintDefinition;

    const lines = verbatimBindingCatalogLines(blueprint);
    expect(lines).toHaveLength(1);
    expect(lines[0]).toContain("property=workOrders");
    expect(lines[0]).toContain(`[relation: ${TEST_RELATION_SPACE}/WorkOrder/v1 via asset]`);
  });
});

describe("handleCreateRuleGroup binding views", () => {
  const ASSET = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
  const DEMO = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };
  const def = (ref: typeof ASSET, props: string[], chain: Array<typeof ASSET>) => ({
    ref,
    implementsChain: chain,
    kind: "asset" as const,
    properties: props.map((identifier) => ({ identifier, category: "text" as never })),
  });
  const index = {
    definitions: new Map([
      ["cdf_cdm:CogniteAsset/v1", def(ASSET, ["name"], [])],
      ["sp_blueprint_demo:BlueprintDemoAsset/v1", def(DEMO, ["corrosionRate"], [ASSET])],
    ]),
    implementers: new Map([["cdf_cdm:CogniteAsset/v1", [def(DEMO, ["corrosionRate"], [ASSET])]]]),
  };
  const rule = (property: string) => ({
    expression: `${property} >= 0.8`,
    fill: "#ef4444",
    propertyBinding: {
      space: ASSET.space,
      view: ASSET.externalId,
      version: ASSET.version,
      property,
      extractor: "NAME",
    },
  });

  it("stores the view that defines the property", () => {
    const result = handleCreateRuleGroup(
      { name: "Corrosion", rules: [rule("corrosionRate")] },
      emptyBlueprint(),
      index
    );
    expect(result.ok).toBe(true);
    const spec = result.data?.[0] as {
      pendingAction?: { rules?: Array<{ propertyBinding?: Record<string, string> }> };
      preview?: { rows?: Array<{ propertyBinding?: Record<string, string> }> };
    };
    expect(spec.pendingAction?.rules?.[0]?.propertyBinding).toMatchObject({
      space: DEMO.space,
      view: DEMO.externalId,
      version: DEMO.version,
      property: "corrosionRate",
    });
    expect(spec.preview?.rows?.[0]?.propertyBinding?.view).toBe(DEMO.externalId);
  });

  it("rejects a property no candidate view defines", () => {
    const result = handleCreateRuleGroup(
      { name: "Nope", rules: [rule("wearIndex")] },
      emptyBlueprint(),
      index
    );
    expect(result.ok).toBe(false);
    expect(result.text).toContain("Wear Index isn't in CogniteAsset or the views that extend it");
  });
});
